-- Durable daily exports survive raw Parquet expiration and full refresh.
{% if execute and run_query("SELECT count(*) FROM glob('../data/history/*.csv')").rows[0][0] > 0 %}
SELECT * FROM read_csv('../data/history/*.csv', header=true,
  columns={'bucket':'TIMESTAMPTZ','source':'VARCHAR','metric':'VARCHAR','revision':'BIGINT',
           'dimension':'VARCHAR','n':'BIGINT','positive':'BIGINT','neutral':'BIGINT','negative':'BIGINT'})
{% else %}
SELECT NULL::TIMESTAMPTZ AS bucket,NULL::VARCHAR AS source,NULL::VARCHAR AS metric,
       NULL::BIGINT AS revision,NULL::VARCHAR AS dimension,NULL::BIGINT AS n,
       NULL::BIGINT AS positive,NULL::BIGINT AS neutral,NULL::BIGINT AS negative
WHERE false
{% endif %}
