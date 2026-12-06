# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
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

# CELL ********************

# Parametros passados pelo Pipeline (Obtidos a partir do Orquestrador)
source_storage = 'lh_bronze'
source_tables = 'Address|Customer|CustomerAddress'

target_storage = 'lh_silver'
target_table = 'Customers'
target_mode = 'merge' # Opções : Overwrite, Append e Merge

target_key = ''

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

display(df['Customer'])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
