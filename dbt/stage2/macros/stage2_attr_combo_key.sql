{% macro stage2_attr_combo_key(product_id, brand, category_id) -%}
    {# 상품·브랜드·카테고리 순서의 JSON 배열을 UTF-8 SHA-256 키로 변환한다. #}
    encode(
        sha256(convert_to(jsonb_build_array({{ product_id }}, {{ brand }}, {{ category_id }})::text, 'UTF8')),
        'hex'
    )
{%- endmacro %}
