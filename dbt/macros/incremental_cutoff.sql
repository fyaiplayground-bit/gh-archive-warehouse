{#
  incremental_cutoff(date_expr, lookback_days=2)

  Returns a LITERAL date for incremental filters: (latest date already in this table) - lookback_days.
  e.g.  where dt >= {{ incremental_cutoff('event_date') }}   ->   where dt >= date '2026-10-05' - interval '2' day

  Why a literal and not a subquery: Athena can only skip partitions (silver dt=..., Iceberg partitions)
  when the filter is a constant it knows before reading. A subquery like (select max(...) from this)
  can leave it reading every partition - the full-history scan this is meant to stop.

  The query runs at execution time (execute = true); during parsing it returns a harmless placeholder.
  If the table is empty, it returns 1900-01-01, i.e. read everything.
#}
{% macro incremental_cutoff(date_expr, lookback_days=2) -%}
    {%- set max_date = none -%}
    {%- if execute -%}
        {%- set result = run_query('select max(' ~ date_expr ~ ') from ' ~ this) -%}
        {%- set max_date = result.columns[0].values()[0] -%}
    {%- endif -%}
    {%- if max_date is none -%}
        date '1900-01-01'
    {%- else -%}
        date '{{ max_date }}' - interval '{{ lookback_days }}' day
    {%- endif -%}
{%- endmacro %}