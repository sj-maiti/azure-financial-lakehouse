"""Generate ADF resource bodies for an existing factory; no credentials embedded."""
import argparse
import json
from pathlib import Path

FEEDS = {'customers':('customer_events','customer_id, sequence, segment, effective_at'),
         'transactions':('transaction_events','transaction_id, sequence, customer_id, branch_id, amount, currency, event_at')}

def expr(value): return {'value':value,'type':'Expression'}
def ref(name, typ='LinkedServiceReference', **kwargs): return {'referenceName':name,'type':typ,**kwargs}
def dataset(name, linked, kind, properties, params=None):
    return {'name':name,'properties':{'linkedServiceName':ref(linked),'type':kind,'typeProperties':properties,**({'parameters':params} if params else {})}}
def lookup(name, query, depends=None):
    return {'name':name,'type':'Lookup','dependsOn':depends or [],'typeProperties':{'source':{'type':'AzureSqlSource','sqlReaderQuery':query},'dataset':ref('finance_sql','DatasetReference'),'firstRowOnly':True}}
def after(name): return [{'activity':name,'dependencyConditions':['Succeeded']}]

def build(filesystem):
    resources=[]
    # Configure linked services finance_sql_ls and finance_adls_ls before deploying.
    resources.append(('datasets',dataset('finance_sql','finance_sql_ls','AzureSqlTable',{'schema':'dbo','table':'ingestion_watermark'})))
    resources.append(('datasets',dataset('finance_landing','finance_adls_ls','Json',{'location':{'type':'AzureBlobFSLocation','fileSystem':filesystem,'folderPath':expr('@dataset().folder'),'fileName':expr('@dataset().file')}},{'folder':{'type':'String'},'file':{'type':'String'}})))
    for feed,(table,columns) in FEEDS.items():
        low="@activity('old_watermark').output.firstRow.wm"; high="@activity('high_watermark').output.firstRow.wm"
        # Immutable append-only events, globally increasing ingestion_id within each feed.
        q=expr(f"@concat('SELECT {columns} FROM dbo.{table} WHERE ingestion_id > ',string({low[1:]}),' AND ingestion_id <= ',string({high[1:]}))")
        copy={'name':'copy_delta','type':'Copy','dependsOn':[], 'policy':{'retry':2,'retryIntervalInSeconds':30},
              'inputs':[ref('finance_sql','DatasetReference')],
              'outputs':[ref('finance_landing','DatasetReference',parameters={'folder':feed,'file':expr(f"@concat('delta_',string({low[1:]}),'_',string({high[1:]}),'.json')")})],
              'typeProperties':{'source':{'type':'AzureSqlSource','sqlReaderQuery':q},'sink':{'type':'JsonSink','storeSettings':{'type':'AzureBlobFSWriteSettings'},'formatSettings':{'type':'JsonWriteSettings','filePattern':'setOfObjects'}}}}
        advance={'name':'advance_watermark','type':'SqlServerStoredProcedure','dependsOn':after('copy_delta'),'linkedServiceName':ref('finance_sql_ls'),
                 'typeProperties':{'storedProcedureName':'dbo.advance_watermark','storedProcedureParameters':{'feed':{'value':feed,'type':'String'},'old_id':{'value':expr(low),'type':'Int64'},'new_id':{'value':expr(high),'type':'Int64'}}}}
        activities=[lookup('old_watermark',f"SELECT last_id AS wm FROM dbo.ingestion_watermark WHERE feed = '{feed}'"),
                    lookup('high_watermark',f'SELECT COALESCE(MAX(ingestion_id), 0) AS wm FROM dbo.{table}',after('old_watermark')),
                    {'name':'has_changes','type':'IfCondition','dependsOn':after('high_watermark'),'typeProperties':{'expression':expr(f"@greater({high[1:]},{low[1:]})"),'ifTrueActivities':[copy,advance],'ifFalseActivities':[]}}]
        resources.append(('pipelines',{'name':f'ingest_{feed}','properties':{'concurrency':1,'activities':activities}}))
    resources.append(('pipelines',{'name':'ingest_finance','properties':{'concurrency':1,'activities':[{'name':feed,'type':'ExecutePipeline','typeProperties':{'pipeline':ref('ingest_'+feed,'PipelineReference'),'waitOnCompletion':True}} for feed in FEEDS]}}))
    return resources

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--filesystem',default='landing');p.add_argument('--out',type=Path,default=Path('adf/generated'));a=p.parse_args()
    for kind,body in build(a.filesystem):
        f=a.out/kind/(body['name']+'.json');f.parent.mkdir(parents=True,exist_ok=True);f.write_text(json.dumps(body,indent=2)+'\n');print(f)
