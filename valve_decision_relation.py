"""Small immutable decision relation; no source money or source table writes."""
import datetime,io,hashlib
from decimal import Decimal
import pyarrow as pa
import pyarrow.parquet as pq
from native_classification_corrections import canonical,validate

def parquet_bytes(authority,columns):
 rows=validate(authority,columns);fields=[]
 money=('net_usd','original_projected_usd','exact_source_extension_usd')
 for col in columns:
  t=(pa.decimal128(38,14)if col in money else pa.int32()if col=='fiscal_year'
      else pa.int64()if col=='rounding_adjustment_cents'else pa.date32()if col=='action_date'
      else pa.list_(pa.string())if col=='platform_ids'else pa.string())
  fields.append(pa.field('prior_'+col,t))
 fields.extend(pa.field(n,pa.string())for n in ('target_product','target_work','decision_id'))
 output=[]
 for d in rows:
  r={}
  for col,v in d['before'].items():
   if v is not None and col in money:v=Decimal(v)
   elif v is not None and col=='action_date':v=datetime.date.fromisoformat(v)
   r['prior_'+col]=v
  r.update(target_product=d['target']['product_technology'],target_work=d['target']['work_type'],decision_id=d['decision_id'])
  output.append(r)
 stream=io.BytesIO();pq.write_table(pa.Table.from_pylist(output,schema=pa.schema(fields)),stream,
     compression='zstd',version='2.6');raw=stream.getvalue()
 payload=[{'before':d['before'],'target':d['target'],'decision_id':d['decision_id']}for d in rows]
 return raw,hashlib.sha256(canonical(payload)).hexdigest(),fields
