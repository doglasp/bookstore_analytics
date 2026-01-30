with source as (
    -- Pega os dados que o Prefect carregou no DuckDB (schema raw_data)
    select * from {{ source('livraria_origem', 'books') }}
),

renamed as (
    select
        id as livro_id,
        title as titulo,
        -- Transformação: Converte preço de Texto para Decimal
        TRY_CAST(price AS DOUBLE) as preco,
        
        -- Transformação: Traduz a disponibilidade para Booleano
        case 
            when availability = 'In Stock' then true 
            else false 
        end as esta_disponivel,
        
        -- Mantendo outros campos úteis se houver
        rating,
        upc
    from source
)

select * from renamed
