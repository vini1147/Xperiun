# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

%run nb_functions

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Configurações da sessão Spark
spark.conf.set('spark.sql.CaseSensitive',True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Bibliotecas necessárias
import sempy.fabric as fabric
from pyspark.sql import functions as F
from pyspark.sql import Window as W

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Obtenção do Workspace ID e do Workspace Name
workspace_id = fabric.get_notebook_workspace_id()
workspace_name = fabric.resolve_workspace_name()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

# Parametros passados pelo Pipeline (Obtidos a partir do Orquestrador)
source_storage = 'lh_bronze'
source_tables = 'SalesOrderDetail|SalesOrderHeader'

target_storage = 'lh_silver'
target_table = 'Sales'
target_mode = 'merge' # Opções : Overwrite, Append e Merge

target_key = 'SalesOrderDetailID'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Caminho absoluto para o destino (tabela Delta)

path_silver = (
    f'abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/'
    f'{target_storage}.Lakehouse/Tables/{target_table}'
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Leitura das tabelas

# Split das tabelas em lista para a iteração
source_tables = source_tables.split('|')

# Dicionário para armazenar os DFs
df = {}

# Iterador para criacao dos Dataframes
for table in source_tables:
    # Caminhos absolutos para a origem (tabelas Delta)
    path_bronze = (
        f'abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/'
        f'{source_storage}.Lakehouse/Tables/{table}'
    )

    # Faz a leitura e armazena cada tabela em seu respectivo Dataframe
    df[table] = spark.read.format('delta').load(path_bronze)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Selecao de colunas e linhas
df_sales_order = (
    df['SalesOrderHeader']
    .select(
        'SalesOrderID',
        'CustomerID',
        'ShipToAddressID',
        'BillToAddressID',
        F.to_date('OrderDate').alias('OrderDate'),
        F.to_date('DueDate').alias('DueDate'),
        F.to_date('ShipDate').alias('ShipDate'),
        'SalesOrderNumber',
        'PurchaseOrderNumber',
        'AccountNumber',
        'SubTotal',
        'TaxAmt',
        'Freight',
        'TotalDue',
        F.to_date('ModifiedDate').alias('OrderModifiedDate')
    )
)

df_sales_detail = (
    df['SalesOrderDetail']
    .select(
        'SalesOrderID',
        'SalesOrderDetailID',
        'ProductID',
        'OrderQty',
        'UnitPrice',
        'UnitPriceDiscount',
        'LineTotal',
        F.to_date('ModifiedDate').alias('DetailModifiedDate')
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Criação do Dataframe principal

df_join = (
    df_sales_detail
    .join( df_sales_order, 'SalesOrderID', how = 'inner')
)

# Adiciona colunas de controle
df_join = (
    df_join
    .withColumn('ModifiedDate', F.greatest( 
        F.col('OrderModifiedDate'),
        F.col('DetailModifiedDate')
    ))
    .withColumn( 'UpdatedDate', F.current_date() )
)

# Remove colunas desnecessárias
df_join = (
    df_join
    .drop(
        'OrderModifiedDate',
        'DetailModifiedDate'
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Particionamento pelo cabeçalho (Header)

window = W.partitionBy('SalesOrderID')

# Criação do DataFrame final
df_final = (
    df_join
    .withColumn(
        'OrderQtyTotal',
        F.sum('OrderQty')
        .over(window)
    )
)

df_final = (
    df_final
    .select(
       # Colunas de IDs
        "SalesOrderID",
        "SalesOrderDetailID",
        "ProductID",
        "CustomerID",
        "ShipToAddressID",
        "BillToAddressID",
        # Colunas de Datas
        "OrderDate",
        "DueDate",
        "ShipDate",
        # Dimensões Degeneradas
        "SalesOrderNumber",
        "PurchaseOrderNumber",
        "AccountNumber",
        # Colunas de Valores Originais
        "OrderQty",
        "UnitPrice",
        "UnitPriceDiscount",
        "LineTotal",
        "SubTotal",
        "TaxAmt",
        "Freight",
        "TotalDue",
        # Colunas de Valores Rateados
        ( F.col("SubTotal") * F.col("OrderQty") / F.col("OrderQtyTotal") ).alias("SubTotalRatio"),
        ( F.col("TaxAmt") * F.col("OrderQty") / F.col("OrderQtyTotal") ).alias("TaxAmtRatio"),
        ( F.col("Freight") * F.col("OrderQty") / F.col("OrderQtyTotal") ).alias("FreightRatio"),
        ( F.col("TotalDue") * F.col("OrderQty") / F.col("OrderQtyTotal") ).alias("TotalDueRatio"),
        # Colunas de Controle
        'ModifiedDate',
        'UpdatedDate'
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Gravação da tabela de acordo com o modo atribuido
if target_mode == 'merge':
    save_merge(df_final, path_silver, target_key)
else:
    df_final.write.format('delta').mode('overwrite').save(path)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
