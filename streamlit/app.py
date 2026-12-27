"""Application Streamlit : tester le modèle et suivre la satisfaction des produits."""
import os
from math import log1p

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

MODELE = os.environ.get("MODELE", "/lake/models/sentiment")
BLEU = "#2a78d6"

st.set_page_config(page_title="Satisfaction produits", layout="wide")


# ---------- Accès aux données ----------
@st.cache_resource(show_spinner="Chargement du modèle Spark (une seule fois)...")
def charger_modele():
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName("streamlit").master("local[1]")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark, PipelineModel.load(MODELE)


def predire(titre, avis, achat_verifie):
    """Mêmes variables que gold.features ; renvoie le score « négatif » entre 0 et 1."""
    from pyspark.ml.functions import vector_to_array

    spark, modele = charger_modele()
    texte = f"{titre} {avis}"
    ligne = spark.createDataFrame(
        [(texte, log1p(len(texte)), 1.0 if achat_verifie else 0.0)],
        "texte STRING, longueur DOUBLE, achat_verifie DOUBLE")
    r = modele.transform(ligne).select(vector_to_array("probability")[1].alias("p")).first()
    return float(r["p"])


@st.cache_data(ttl=60, show_spinner=False)
def lire(sql, params=None):
    """Lecture seule, avec le compte « lecteur » (aucun accès aux avis bruts)."""
    db = psycopg2.connect(host=os.environ.get("PGHOST", "postgres"), port=os.environ.get("PGPORT", "5432"),
                          dbname="amazon", user="lecteur", password=os.environ["LECTEUR_PASSWORD"],
                          connect_timeout=5)
    try:
        with db.cursor() as cur:
            cur.execute(sql, params)
            return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])
    finally:
        db.close()


def nombre(n):
    return f"{int(n):,}".replace(",", " ")


def pourcent(x):
    return "–" if pd.isna(x) else f"{x * 100:.1f} %".replace(".", ",")


# ---------- Pages ----------
def page_modele():
    st.subheader("Tester le modèle sur un avis")
    st.caption("Le modèle a été entraîné sur des avis Amazon en anglais : écrivez l'avis en anglais. "
               "Le texte saisi n'est pas enregistré.")

    exemples = {
        "Avis négatif": ("Stopped working", "The controller broke after two days. Waste of money, do not buy."),
        "Avis positif": ("Great game", "My son loves it. Excellent graphics and easy to play."),
    }
    for col, (nom, (titre, avis)) in zip(st.columns([1, 1, 4]), exemples.items()):
        if col.button(f"Exemple : {nom.lower()}"):
            st.session_state["titre"], st.session_state["avis"] = titre, avis

    with st.form("prediction"):
        titre = st.text_input("Titre", key="titre")
        avis = st.text_area("Avis", key="avis", height=120)
        verifie = st.checkbox("Achat vérifié", value=True)
        envoye = st.form_submit_button("Analyser", type="primary")

    if not envoye:
        return
    if not avis.strip():
        st.warning("Écrivez d'abord un avis.")
        return
    try:
        p = predire(titre.strip(), avis.strip(), verifie)
    except Exception as e:
        st.error("Le modèle n'a pas pu être utilisé. Lancez d'abord run_ml.bat, puis réessayez.")
        st.code(str(e)[:500])
        return

    if p >= 0.5:
        st.error(f"Avis **négatif** (score {pourcent(p)})", icon="👎")
    else:
        st.success(f"Avis **positif** (score négatif {pourcent(p)})", icon="👍")
    st.progress(p)
    st.caption("Score du modèle : 0 % = positif, 100 % = négatif, seuil à 50 %. "
               "Ce n'est pas une probabilité exacte, car les avis négatifs, plus rares, "
               "ont reçu plus de poids à l'entraînement.")


def page_tableau():
    if st.button("Actualiser"):
        lire.clear()
    try:
        kpi = lire("SELECT bronze_total, silver_total FROM monitoring_kpi")
        mensuel = lire("SELECT mois, nb_avis, taux_negatifs FROM gold_mensuel WHERE mois >= '2010-01-01' ORDER BY mois")
        alertes = lire("SELECT parent_asin, nb_recents, taux_recent, taux_avant, hausse FROM gold_alertes ORDER BY hausse DESC")
        nb_produits = lire("SELECT COUNT(*) AS n FROM gold_produits")
    except Exception as e:
        st.error("La base ne répond pas, ou les tables Gold n'existent pas encore "
                 "(run_export.bat, run_metrics.bat, puis appliquer_gouvernance.bat).")
        st.code(str(e)[:500])
        return

    c = st.columns(4)
    if len(kpi):
        c[0].metric("Événements reçus (Bronze)", nombre(kpi.bronze_total[0]))
        c[1].metric("Avis validés (Silver)", nombre(kpi.silver_total[0]))
    c[2].metric("Produits suivis", nombre(nb_produits.n[0]))
    c[3].metric("Produits en alerte", len(alertes))

    st.subheader("Part d'avis négatifs par mois")
    if mensuel.empty:
        st.info("Aucune donnée : relancez run_export.bat.")
    else:
        mensuel["mois"] = pd.to_datetime(mensuel["mois"])
        survol = alt.selection_point(on="pointerover", nearest=True, fields=["mois"], empty=False)
        base = alt.Chart(mensuel).encode(
            x=alt.X("mois:T", title=None, axis=alt.Axis(format="%Y", tickCount="year", grid=False)),
            y=alt.Y("taux_negatifs:Q", title=None, axis=alt.Axis(format="%", tickCount=5)))
        points = base.mark_circle(size=80, color=BLEU).encode(
            opacity=alt.condition(survol, alt.value(1), alt.value(0)),
            tooltip=[alt.Tooltip("mois:T", title="Mois", format="%m/%Y"),
                     alt.Tooltip("taux_negatifs:Q", title="Avis négatifs", format=".1%"),
                     alt.Tooltip("nb_avis:Q", title="Nombre d'avis")]).add_params(survol)
        st.altair_chart((base.mark_line(color=BLEU, strokeWidth=2) + points).properties(height=280),
                        use_container_width=True)

    st.subheader("Produits en alerte")
    st.caption("Au moins 5 avis sur les 12 derniers mois et une hausse d'au moins 20 points des avis négatifs.")
    if alertes.empty:
        st.info("Aucun produit en alerte.")
    else:
        vue = alertes.copy()
        vue["hausse"] = vue["hausse"].map(lambda x: f"+{x * 100:.0f} points")
        for col in ("taux_recent", "taux_avant"):
            vue[col] = vue[col].map(pourcent)
        vue.columns = ["Produit", "Avis récents", "Négatifs (12 mois)", "Négatifs (avant)", "Hausse"]
        st.dataframe(vue, hide_index=True, use_container_width=True)

    st.subheader("Chercher un produit")
    code = st.text_input("Code du produit (parent_asin)", placeholder="B094Y1G4F4").strip().upper()
    if code:
        p = lire("SELECT nb_avis, note_moyenne, taux_negatifs FROM gold_produits WHERE parent_asin = %s", (code,))
        if p.empty:
            st.warning("Produit introuvable.")
        else:
            c = st.columns(3)
            c[0].metric("Nombre d'avis", nombre(p.nb_avis[0]))
            c[1].metric("Note moyenne", f"{p.note_moyenne[0]:.2f} / 5".replace(".", ","))
            c[2].metric("Avis négatifs", pourcent(p.taux_negatifs[0]))


st.title("Satisfaction produits")
onglet_modele, onglet_tableau = st.tabs(["Tester le modèle", "Tableau de bord"])
with onglet_modele:
    page_modele()
with onglet_tableau:
    page_tableau()
