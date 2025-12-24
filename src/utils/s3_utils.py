"""S3 utility functions for uploading and managing district court data."""
import json
import shutil
import tarfile
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Dict, List

from src.models import IndexFileV2, IndexPart

try:
    import boto3
    from boto3.s3.transfer import TransferConfig
    from botocore import UNSIGNED
    from botocore.client import Config
    S3_AVAILABLE = True
    s3_client = boto3.client("s3")
    s3_client_unsigned = boto3.client("s3", config=Config(signature_version=UNSIGNED))
except ImportError as e:
    print(f"S3 dependencies not available: {e}")
    S3_AVAILABLE = False

try:
    import pandas as pd
    PANDAS_AVAILABLE = True
except ImportError:
    PANDAS_AVAILABLE = False

from tqdm import tqdm

S3_READ_BUCKET = "indian-district-court-judgments"
S3_WRITE_BUCKET = "indian-district-court-judgments"


def format_size(size_bytes: int) -> str:
    """Format bytes to human-readable string."""
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if size_bytes < 1024.0:
            return f"{size_bytes:.2f} {unit}"
        size_bytes /= 1024.0
    return f"{size_bytes:.2f} PB"


def utc_now_iso() -> str:
    """Get current UTC time in ISO format."""
    return datetime.utcnow().isoformat() + "Z"


def generate_part_name(timestamp: str) -> str:
    """Generate a unique part name from timestamp."""
    return timestamp.replace(":", "-").replace(".", "-")


def get_partition_key(data_type: str, file_type: str, year: int, state_code: str, 
                     district_code: str, complex_code: str) -> str:
    """Generate S3 partition key path."""
    return f"{data_type}/{file_type}/year={year}/state={state_code}/district={district_code}/complex={complex_code}/"


def get_metadata_index_key(year: int, state_code: str, district_code: str, complex_code: str) -> str:
    """Get S3 key for metadata index file."""
    return f"{get_partition_key('metadata', 'tar', year, state_code, district_code, complex_code)}metadata.index.json"


def get_data_index_key(year: int, state_code: str, district_code: str, complex_code: str) -> str:
    """Get S3 key for data index file."""
    return f"{get_partition_key('data', 'tar', year, state_code, district_code, complex_code)}data.index.json"


def _load_index_v2(read_bucket: str, index_key: str) -> IndexFileV2:
    """Load index file (V2). If missing, return empty V2."""
    try:
        resp = s3_client_unsigned.get_object(Bucket=read_bucket, Key=index_key)
        raw = resp["Body"].read().decode("utf-8")
        data = json.loads(raw)
        return IndexFileV2.model_validate(data)
    except Exception:
        now_iso = utc_now_iso()
        return IndexFileV2(
            file_count=0,
            tar_size=0,
            tar_size_human="0 B",
            updated_at=now_iso,
            parts=[],
        )


def get_existing_files_from_s3(data_type: str, year: int, state_code: str, 
                               district_code: str, complex_code: str) -> List[str]:
    """Get existing files from S3 index."""
    if not S3_AVAILABLE:
        return []
    
    all_files: List[str] = []
    index_key = (
        get_metadata_index_key(year, state_code, district_code, complex_code)
        if data_type == "metadata"
        else get_data_index_key(year, state_code, district_code, complex_code)
    )
    try:
        response = s3_client.get_object(Bucket=S3_READ_BUCKET, Key=index_key)
        raw = response["Body"].read().decode("utf-8")
        data = json.loads(raw)
        for part in data.get("parts", []):
            all_files.extend(part.get("files", []))
    except Exception:
        return []
    return all_files


def upload_large_file_to_s3(file_path: str, bucket: str, key: str,
                           content_type: str = "application/octet-stream") -> bool:
    """Upload a large file to S3 with multipart support."""
    file_path_obj = Path(file_path)
    file_size = file_path_obj.stat().st_size
    print(f"  File size: {format_size(file_size)}")

    try:
        transfer_config = TransferConfig(
            multipart_threshold=5 * 1024 * 1024 * 1024,  # 5GB
            multipart_chunksize=100 * 1024 * 1024,  # 100MB
            use_threads=True,
            max_concurrency=10,
        )

        s3_client.upload_file(
            file_path,
            bucket,
            key,
            ExtraArgs={"ContentType": content_type},
            Config=transfer_config,
        )

        print("  Upload successful")
        return True
    except Exception as e:
        print(f"  Upload failed: {e}")
        return False


def upload_single_file_to_s3(data_type: str, year: int, state_code: str,
                            district_code: str, complex_code: str, 
                            local_file_path: Path) -> bool:
    """Upload a single file to S3."""
    try:
        filename = local_file_path.name
        prefix = get_partition_key(data_type, 'pdf' if data_type == 'data' else 'json',
                                   year, state_code, district_code, complex_code)
        s3_key = f"{prefix}{filename}"

        with open(local_file_path, "rb") as f:
            s3_client.put_object(
                Bucket=S3_WRITE_BUCKET,
                Key=s3_key,
                Body=f,
                ContentType="application/json" if filename.endswith(".json") else "application/pdf",
            )
        return True
    except Exception as e:
        print(f"Failed to upload {local_file_path}: {e}")
        return False


def create_and_upload_tar_file(data_type: str, year: int, state_code: str,
                               district_code: str, complex_code: str,
                               files: List[Path]) -> bool:
    """Create a tar file and upload to S3."""
    if not files:
        return True

    parts_prefix = get_partition_key(data_type, 'tar', year, state_code, district_code, complex_code)
    part_name = generate_part_name(utc_now_iso())
    suffix = ".tar.gz" if data_type == "metadata" else ".tar"
    tar_mode = "w:gz" if data_type == "metadata" else "w"
    part_file_name = part_name + suffix
    part_key = parts_prefix + part_file_name
    content_type = "application/x-tar.gz" if data_type == "metadata" else "application/x-tar"

    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as temp_tar:
        with tarfile.open(temp_tar.name, tar_mode) as tar:
            for file in tqdm(files, desc="Adding files to tar"):
                tar.add(file, arcname=file.name)

        success = upload_large_file_to_s3(temp_tar.name, S3_WRITE_BUCKET, part_key, content_type)
        if success:
            tar_size = Path(temp_tar.name).stat().st_size
            _update_index_file(data_type, year, state_code, district_code, complex_code,
                              files, part_file_name, tar_size)
        return success


def _update_index_file(data_type: str, year: int, state_code: str,
                       district_code: str, complex_code: str,
                       files: List[Path], tar_file_name: str, tar_file_size: int) -> bool:
    """Update the index file with new part information."""
    index_key = (
        get_metadata_index_key(year, state_code, district_code, complex_code)
        if data_type == "metadata"
        else get_data_index_key(year, state_code, district_code, complex_code)
    )
    
    index_data = _load_index_v2(S3_READ_BUCKET, index_key)
    
    new_files = [p.name for p in files]
    size_human = format_size(tar_file_size)
    
    new_part = IndexPart(
        name=tar_file_name,
        files=new_files,
        file_count=len(new_files),
        size=tar_file_size,
        size_human=size_human,
        created_at=utc_now_iso(),
    )
    
    index_data.parts.append(new_part)
    index_data.file_count += len(new_files)
    index_data.tar_size += tar_file_size
    index_data.tar_size_human = format_size(index_data.tar_size)
    index_data.updated_at = utc_now_iso()
    
    s3_client.put_object(
        Bucket=S3_WRITE_BUCKET,
        Key=index_key,
        Body=index_data.model_dump_json(indent=2),
        ContentType="application/json",
    )
    return True


def upload_files_to_s3(data_type: str, year: int, state_code: str,
                       district_code: str, complex_code: str,
                       files: List[Path]) -> bool:
    """Upload files to S3 (both individual and tar)."""
    if not files:
        return True

    # Upload individual files
    for file in files:
        upload_single_file_to_s3(data_type, year, state_code, district_code, complex_code, file)

    # Create and upload tar
    return create_and_upload_tar_file(data_type, year, state_code, district_code, complex_code, files)

