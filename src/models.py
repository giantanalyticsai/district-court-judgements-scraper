"""Data models for district court scraper."""
from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel


class IndexPart(BaseModel):
    """Represents a single tar file part in the index."""
    name: str
    files: List[str]
    file_count: int
    size: int
    size_human: str
    created_at: str


class IndexFileV2(BaseModel):
    """V2 index file format with multiple parts."""
    file_count: int
    tar_size: int
    tar_size_human: str
    updated_at: str
    parts: List[IndexPart]


class CourtComplex(BaseModel):
    """Represents a court complex within a district."""
    code: str
    name: str
    district_code: str
    state_code: str


class District(BaseModel):
    """Represents a district within a state."""
    code: str
    name: str
    state_code: str


class State(BaseModel):
    """Represents a state."""
    code: str
    name: str

