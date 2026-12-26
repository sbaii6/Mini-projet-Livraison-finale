import mlflow
import mlflow.spark
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import IDF, HashingTF, RegexTokenizer, StopWordsRemover, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat_ws, length, log1p, when

spark = SparkSession.builder.appName("train").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Feature engineering. La note sert uniquement à créer le label.
data = (spark.read.format("delta").load("/lake/silver/reviews")
        .where("rating <= 2 OR rating >= 4")
        .withColumn("label", when(col("rating") <= 2, 1.0).otherwise(0.0))
        .withColumn("texte", concat_ws(" ", "title", "review_text"))
        .withColumn("longueur", log1p(length("texte")))
        .withColumn("achat_verifie", col("verified").cast("double"))
        .fillna(0.0, ["achat_verifie"]))

# Découpage temporel : 80 % les plus anciens pour apprendre, 20 % récents pour tester
coupure = data.approxQuantile("ts", [0.8], 0.001)[0]
train = data.where(col("ts") <= coupure)
test = data.where(col("ts") > coupure)

part_neg = train.agg({"label": "avg"}).first()[0]
train = train.withColumn("poids", when(col("label") == 1, 1 - part_neg).otherwise(part_neg))

# 1) Préparation du texte : calculée une seule fois, partagée par les 2 modèles
num_features = 2 ** 12
prep = Pipeline(stages=[
    RegexTokenizer(inputCol="texte", outputCol="mots", pattern="[^a-z']+"),
    StopWordsRemover(inputCol="mots", outputCol="mots_utiles",
                     stopWords=[w for w in StopWordsRemover.loadDefaultStopWords("english")
                                if w not in ("no", "not", "nor", "very")]),
    HashingTF(inputCol="mots_utiles", outputCol="tf", numFeatures=num_features),
    IDF(inputCol="tf", outputCol="tfidf", minDocFreq=3),
    VectorAssembler(inputCols=["tfidf", "longueur", "achat_verifie"], outputCol="features"),
]).fit(train)
train_f = prep.transform(train).cache()
test_f = prep.transform(test).cache()

# 2) Les 2 modèles à comparer
modeles = {
    "regression_logistique": (
        LogisticRegression(weightCol="poids", regParam=0.05, maxIter=10),
        {"reg_param": 0.05, "max_iter": 10}),
    "naive_bayes": (
        NaiveBayes(weightCol="poids", modelType="multinomial", smoothing=1.0),
        {"smoothing": 1.0}),
}

mlflow.set_experiment("avis_negatifs")
meilleur_nom, meilleur_f1, meilleur_modele, meilleur_run_id = None, -1, None, None

for nom, (algo, params) in modeles.items():
    with mlflow.start_run(run_name=nom) as run:
        clf = algo.fit(train_f)
        pred = clf.transform(test_f).cache()

        counts = {(r["label"], r["prediction"]): r["count"]
                  for r in pred.groupBy("label", "prediction").count().collect()}
        vp, fp, fn = counts.get((1.0, 1.0), 0), counts.get((0.0, 1.0), 0), counts.get((1.0, 0.0), 0)
        precision = vp / max(vp + fp, 1)
        rappel = vp / max(vp + fn, 1)
        metrics = {
            "auc_pr": BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(pred),
            "auc_roc": BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(pred),
            "precision": precision,
            "rappel": rappel,
            "f1": 2 * precision * rappel / max(precision + rappel, 1e-9),
            "nb_train": train_f.count(),
            "nb_test": pred.count(),
        }
        mlflow.log_param("modele", nom)
        mlflow.log_param("num_features", num_features)
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)

        # Modèle complet = préparation du texte + classifieur
        modele_complet = PipelineModel(stages=prep.stages + [clf])
        chemin = f"/lake/models/{nom}"
        modele_complet.write().overwrite().save(chemin)
        mlflow.log_artifacts(chemin, "model")
        mlflow.set_tag("modele_sauvegarde", chemin)

        print(f"--- {nom} ---")
        for k, v in metrics.items():
            print("METRIQUE", k, "=", round(v, 3))
        print("MATRICE (label, prediction) :", counts)

        if metrics["f1"] > meilleur_f1:
            meilleur_nom, meilleur_f1, meilleur_modele = nom, metrics["f1"], modele_complet
            meilleur_run_id = run.info.run_id

# 3) Le meilleur modèle est gardé pour la suite de la chaîne
meilleur_modele.write().overwrite().save("/lake/models/sentiment")
print(f"MEILLEUR MODELE : {meilleur_nom} (f1 = {meilleur_f1:.3f})")

# On marque le meilleur run dans MLflow
with mlflow.start_run(run_id=meilleur_run_id):
    mlflow.set_tag("meilleur_modele", "oui")

spark.stop()
