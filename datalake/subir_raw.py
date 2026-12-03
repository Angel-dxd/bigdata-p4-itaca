"""Sube data/raw de P4 a raw/urbano/ respetando la estructura del recolector, sin sobrescribir."""
import os
from pathlib import Path

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

BUCKET = "datalake"
PREFIJO = "raw/urbano"
RAIZ = Path(__file__).resolve().parent.parent
DATA_RAW = RAIZ / "data" / "raw"

# Solo lo que deja el recolector y la carga del histórico (sin nifi/ ni JSON sueltos)
CARPETAS = ["trafico", "calidad_aire", "meteo", "_registro"]

# Único fichero que crece en cada ejecución: se sustituye siempre por la versión nueva
REGISTRO = "_registro/ejecuciones.csv"

load_dotenv(RAIZ / ".env")
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="admin",
    aws_secret_access_key=os.getenv("MINIO_PASSWORD"),
    config=Config(signature_version="s3v4"),
    region_name="us-east-1",
)


def existe(clave):
    try:
        s3.head_object(Bucket=BUCKET, Key=clave)
        return True
    except ClientError:
        return False


subidos = omitidos = 0
for carpeta in CARPETAS:
    for fichero in sorted((DATA_RAW / carpeta).rglob("*")):
        if not fichero.is_file() or fichero.name.startswith("."):
            continue
        relativa = fichero.relative_to(DATA_RAW).as_posix()   # trafico/espiras/fecha=.../x.parquet
        clave = f"{PREFIJO}/{relativa}"
        if relativa != REGISTRO and existe(clave):            # raw no se sobrescribe
            omitidos += 1
            continue
        s3.upload_file(str(fichero), BUCKET, clave)
        print("subido", clave)
        subidos += 1

print(f"Subidos: {subidos} · ya existían: {omitidos}")
