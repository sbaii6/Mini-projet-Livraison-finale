-- Compte en lecture seule pour Superset et Grafana (moindre privilège).
SELECT format('CREATE ROLE lecteur LOGIN PASSWORD %L', :'pwd')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lecteur') \gexec
ALTER ROLE lecteur WITH LOGIN PASSWORD :'pwd';
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM lecteur;
GRANT CONNECT ON DATABASE amazon TO lecteur;
GRANT USAGE ON SCHEMA public TO lecteur;
GRANT SELECT ON gold_mensuel, gold_produits, gold_alertes, gold_qualite,
                monitoring_flux, monitoring_kpi, catalogue_tables, catalogue_colonnes TO lecteur;
-- Vérification : lit_reviews doit valoir f (faux), lit_gold doit valoir t (vrai)
SELECT has_table_privilege('lecteur', 'reviews', 'SELECT') AS lit_reviews,
       has_table_privilege('lecteur', 'gold_mensuel', 'SELECT') AS lit_gold;
