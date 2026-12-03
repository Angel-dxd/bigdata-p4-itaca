"""Capturas correctas por fuente y día frente a las esperadas, leyendo el registro de raw/urbano."""
import io
import os
from pathlib import Path

import boto3
import pandas as pd
from botocore.client import Config
from dotenv import load_dotenv

BUCKET = "datalake"
CLAVE = "raw/urbano/_registro/ejecuciones.csv"
ESPERADAS = {"espiras": 24, "tramos": 24, "aire": 24, "meteo": 24, "estado": 96, "aemet": 4}

load_dotenv(Path(__file__).resolve().parent.parent / ".env")
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="admin",
    aws_secret_access_key=os.getenv("MINIO_PASSWORD"),
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)

df = pd.read_csv(io.BytesIO(s3.get_object(Bucket=BUCKET, Key=CLAVE)["Body"].read()))
df["dia"] = pd.to_datetime(df["captura_utc"], format="ISO8601").dt.date

# Capturas correctas por fuente y día, incluidos los días sin ninguna (0)
dias = pd.date_range(df["dia"].min(), df["dia"].max()).date
correctas = (
    df[df["ok"] == 1].groupby(["dia", "fuente"]).size()
    .unstack(fill_value=0)
    .reindex(index=dias, columns=list(ESPERADAS), fill_value=0)
)

# Resumen por fuente
resumen = pd.DataFrame({"correctas": correctas.sum(), "esperadas": pd.Series(ESPERADAS) * len(dias)})
resumen["pct"] = (100 * resumen["correctas"] / resumen["esperadas"]).round(1)
print(f"Del {dias[0]} al {dias[-1]} ({len(dias)} días)\n")
print(resumen.to_string(), "\n")

# Días incompletos (alguna fuente por debajo de lo esperado), en Markdown para el README
cabecera = ["Día"] + [f"{f} (/{n})" for f, n in ESPERADAS.items()]
print("| " + " | ".join(cabecera) + " |")
print("|" + "---|" * len(cabecera))
for dia, fila in correctas.iterrows():
    if (fila < pd.Series(ESPERADAS)).any():
        print(f"| {dia} | " + " | ".join(str(v) for v in fila) + " |")
