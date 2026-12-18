"""Generate simple editable Grafana dashboard JSON; checked-in output is auto-provisioned."""
import json
from pathlib import Path

DEST = Path(__file__).resolve().parents[1] / "grafana" / "dashboards"
DS = {"type":"postgres","uid":"ruangsuhu-pg"}

def panel(id,title,sql,xy,typ="table",fmt=None,unit=None,desc=""):
    x,y,w,h=xy
    p={"id":id,"title":title,"description":desc,"type":typ,"gridPos":{"x":x,"y":y,"w":w,"h":h},
       "datasource":DS,"targets":[{"refId":"A","datasource":DS,"editorMode":"code","rawQuery":True,
                                  "rawSql":sql,"format":fmt or ("time_series" if typ=="timeseries" else "table")}],
       "fieldConfig":{"defaults":{"unit":unit or "none","decimals":2 if unit in ("celsius","ms","ops") else None,
                                  "custom":{},"color":{"mode":"palette-classic"}},"overrides":[]},
       "options":{}}
    if typ=="stat":
        p["options"]={"reduceOptions":{"calcs":["lastNotNull"],"fields":"","values":False},"colorMode":"value","graphMode":"none","justifyMode":"auto"}
    if typ=="timeseries":
        p["options"]={"legend":{"displayMode":"list","placement":"bottom","showLegend":True},"tooltip":{"mode":"multi","sort":"none"}}
        p["fieldConfig"]["defaults"]["custom"]={"drawStyle":"line","lineWidth":2,"fillOpacity":8,"showPoints":"auto","spanNulls":False}
    return p

def write(uid,title,panels,time_from="now-30m",time_to="now",refresh="15s"):
    dashboard={"id":None,"uid":uid,"title":title,"tags":["RuangSuhu","PID"],"timezone":"browser",
               "schemaVersion":39,"version":1,"editable":True,"refresh":refresh,
               "time":{"from":time_from,"to":time_to},"timepicker":{},"panels":panels,
               "links":[{"title":"Real-Time","url":"/d/rs-live","type":"link","icon":"dashboard"},
                        {"title":"Historical","url":"/d/rs-history","type":"link","icon":"dashboard"},
                        {"title":"Pipeline","url":"/d/rs-pipeline","type":"link","icon":"dashboard"}]}
    (DEST/f"{uid}.json").write_text(json.dumps(dashboard,ensure_ascii=False,indent=2)+"\n")

write("rs-live","RuangSuhu | Real-time sensor simulasi",[
    panel(1,"Data stream valid","SELECT count(*) AS valid FROM processed_readings WHERE source='stream'",(0,0,6,4),"stat"),
    panel(2,"Sensor aktif (5 menit)","SELECT count(DISTINCT device_id) AS sensors FROM processed_readings WHERE source='stream' AND event_time>now()-interval '5 minutes'",(6,0,6,4),"stat"),
    panel(3,"Rata-rata terbaru","SELECT round(avg(temperature)::numeric,2) AS suhu FROM processed_readings WHERE source='stream' AND event_time>now()-interval '1 minute'",(12,0,6,4),"stat",unit="celsius"),
    panel(4,"Data ditolak","SELECT coalesce(sum(invalid+conflict),0) AS rejected FROM quality_summary WHERE source='stream'",(18,0,6,4),"stat"),
    panel(5,"Suhu rata-rata per ruangan / 1 menit","SELECT window_start AS time, room_id AS metric, average AS value FROM room_windows WHERE source='stream' AND $__timeFilter(window_start) ORDER BY time",(0,4,24,9),"timeseries",unit="celsius",desc="Spark window 1 menit; sumber sintetis."),
    panel(6,"Pembacaan terbaru","SELECT event_time,device_id,room_id,temperature FROM processed_readings WHERE source='stream' ORDER BY event_time DESC LIMIT 20",(0,13,14,7)),
    panel(7,"Kualitas stream","SELECT status, count(*) AS jumlah FROM event_results WHERE source='stream' GROUP BY status ORDER BY jumlah DESC",(14,13,10,7)),
])
write("rs-history","RuangSuhu | Historical analytics PLEIAData",[
    panel(1,"Data historis masuk","SELECT count(*) AS total FROM raw_preview WHERE source='historical'",(0,0,8,4),"stat"),
    panel(2,"Data historis valid","SELECT count(*) AS valid FROM processed_readings WHERE source='historical'",(8,0,8,4),"stat"),
    panel(3,"Data historis bermasalah","SELECT count(*) AS rejected FROM quarantine WHERE source='historical'",(16,0,8,4),"stat"),
    panel(4,"Tren suhu ruang / 1 jam","SELECT window_start AS time,room_id AS metric,average AS value FROM room_windows WHERE source='historical' AND room_id IN ('A-34','A-61','A-64') AND $__timeFilter(window_start) ORDER BY time",(0,4,24,9),"timeseries",unit="celsius",desc="Tiga ruang contoh; tabel di bawah memuat seluruh ruang."),
    panel(5,"Agregasi seluruh ruang","SELECT room_id,count,average,minimum,maximum FROM room_summary WHERE source='historical' ORDER BY room_id",(0,13,14,9)),
    panel(6,"Kualitas data historis","SELECT reason,count(*) AS jumlah FROM event_results WHERE source='historical' AND status<>'valid' GROUP BY reason ORDER BY jumlah DESC",(14,13,10,9)),
    panel(7,"Baseline Case Based (A-34)","SELECT room_id,count,average,minimum,maximum FROM room_summary WHERE source='baseline' AND room_id='A-34'",(0,22,24,4)),
],time_from="2021-12-31T00:00:00Z",time_to="2022-01-01T00:00:00Z",refresh="")
write("rs-pipeline","RuangSuhu | Pipeline health & data quality",[
    panel(1,"Raw deliveries","SELECT count(*) AS total FROM raw_preview",(0,0,6,4),"stat"),
    panel(2,"Events classified","SELECT count(*) AS total FROM event_results",(6,0,6,4),"stat"),
    panel(3,"Failed runs (24h)","SELECT count(*) AS failures FROM pipeline_runs WHERE status='failed' AND started_at>now()-interval '24 hours'",(12,0,6,4),"stat"),
    panel(4,"Usia hasil stream terakhir","SELECT extract(epoch FROM now()-max(finished_at)) AS seconds FROM pipeline_runs WHERE component='stream' AND status='success'",(18,0,6,4),"stat",unit="s",desc="Heartbeat: bila meningkat terus, periksa simulator/stream."),
    panel(5,"Kualitas per sumber","SELECT source,total,valid,invalid,duplicate,conflict FROM quality_summary ORDER BY source",(0,4,24,6)),
    panel(13,"Rekap sensor per 10 menit | interval selesai","SELECT window_start,window_end,room_id,samples,round(average::numeric,2) AS rata_c,minimum,maximum,updated_at FROM sensor_batch_10m ORDER BY window_start DESC,room_id LIMIT 60",(0,10,15,8),desc="Hanya data valid. Menunggu interval pertama selesai dan batch dijalankan."),
    panel(14,"Prefect | riwayat batch sensor","SELECT started_at,status,processed,message FROM pipeline_runs WHERE component='batch' AND source='stream' ORDER BY run_id DESC LIMIT 15",(15,10,9,8)),
    panel(6,"Throughput pengolahan snapshot","SELECT finished_at AS time,component AS metric,processed*1000.0/nullif(elapsed_ms,0) AS value FROM pipeline_runs WHERE status='success' AND component<>'batch' AND $__timeFilter(finished_at) ORDER BY time",(0,18,12,8),"timeseries",unit="ops",desc="Baris yang diklasifikasi per detik, bukan laju pesan baru Kafka."),
    panel(7,"Latensi klasifikasi pertama (stream)","SELECT date_trunc('minute',first_processed_at) AS time,avg(extract(epoch FROM first_processed_at-received_at)*1000) AS value FROM raw_preview WHERE source='stream' AND first_processed_at IS NOT NULL AND $__timeFilter(first_processed_at) GROUP BY 1 ORDER BY 1",(12,18,12,8),"timeseries",unit="ms",desc="Sejak raw tersimpan sampai klasifikasi pertama selesai."),
    panel(8,"Riwayat workflow / micro-batch","SELECT started_at,component,source,status,received,processed,round(elapsed_ms::numeric,1) AS ms,message FROM pipeline_runs ORDER BY run_id DESC LIMIT 25",(0,26,24,8)),
    panel(9,"Notifikasi kegagalan lokal","SELECT created_at,component,severity,message FROM notifications ORDER BY notification_id DESC LIMIT 20",(0,34,24,6)),
    panel(10,"Raw data (sebelum transformasi)","SELECT raw_id,source,payload FROM raw_preview WHERE source='historical' ORDER BY raw_id LIMIT 20",(0,40,12,9)),
    panel(11,"Hasil validasi / karantina","SELECT raw_id,source,event_id,device_id,status,reason FROM event_results WHERE source='historical' AND status<>'valid' ORDER BY raw_id LIMIT 20",(12,40,12,9)),
    panel(12,"Duplikat dan konflik streaming","SELECT raw_id,event_id,device_id,status,reason FROM event_results WHERE source='stream' AND status IN ('duplicate','conflict','invalid') ORDER BY raw_id DESC LIMIT 50",(0,49,24,7)),
])
