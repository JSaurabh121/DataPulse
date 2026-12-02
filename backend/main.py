
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from backend.database import check_database
from backend.analytics import router


app = FastAPI(
    title="DataPulse API",
    description="E-commerce Data Engineering and Analytics API",
    version="1.0.0",
)


app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


app.include_router(router)


@app.get("/")
def root():
    return {
        "project": "DataPulse",
        "message": "DataPulse API is running",
        "version": "1.0.0",
        "docs": "/docs",
    }


@app.get("/health")
def health():
    database_status = check_database()

    return {
        "api": "healthy",
        "database": database_status,
    }
