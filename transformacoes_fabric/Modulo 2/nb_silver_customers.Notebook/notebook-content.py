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
source_tables = 'Address|Customer|CustomerAddress'

target_storage = 'lh_silver'
target_table = 'Customers'
target_mode = 'merge' # Opções : Overwrite, Append e Merge

target_key = 'CustomerID'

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
df_address =(
    df['Address']
    .select(
        'AddressID',
        'AddressLine1',
        'AddressLine2',
        'City',
        'StateProvince',
        'CountryRegion',
        'PostalCode',
        F.to_date('ModifiedDate').alias('AddressModifiedDate')
    )
)

df_customer = (
    df['Customer']
    .select(
        'CustomerID',
        'Title',
        'FirstName',
        'MiddleName',
        'LastName',
        'Suffix',
        'CompanyName',
        'SalesPerson',
        'EmailAddress',
        F.to_date('ModifiedDate').alias('CustomerModifiedDate')
    )
)

df_bridge = (
    df['CustomerAddress']
    .select(
        'CustomerID',
        'AddressID',
        F.to_date('ModifiedDate').alias('BridgeModifiedDate')
    )
    .where(F.col('AddressType') == 'Main Office')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Criação do Dataframe principal

df_final = (
    df_customer
    .join( df_bridge, 'CustomerID', how = 'left')
    .join( df_address, 'AddressID', how = 'left')
)

# Adiciona colunas de controle
df_final = (
    df_final
    .withColumn('ModifiedDate', F.greatest( 
        F.col('AddressModifiedDate'),
        F.col('CustomerModifiedDate'),
        F.col('BridgeModifiedDate')
    ))
    .withColumn( 'UpdatedDate', F.current_date() )
)

# Remove colunas desnecessárias
df_final = (
    df_final
    .drop(
        'AddressID',
        'AddressModifiedDate',
        'CustomerModifiedDate',
        'BridgeModifiedDate'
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
