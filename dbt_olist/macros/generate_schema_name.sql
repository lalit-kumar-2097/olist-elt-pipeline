{% macro generate_schema_name(custom_schema_name, node) %}
    
    {# If no custom schema is provided, fallback to target.schema #}
    {% if custom_schema_name is none %}
        {{ target.schema }}
    {% else %}
        {{ custom_schema_name | upper }}
    {% endif %}

{% endmacro %}