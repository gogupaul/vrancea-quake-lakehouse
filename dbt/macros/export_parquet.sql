{% macro export_parquet(layer) %}
  copy {{ this }} to '{{ env_var("QUAKE_DATA_DIR") }}/{{ layer }}/{{ this.identifier }}.parquet' (format parquet)
{% endmacro %}
