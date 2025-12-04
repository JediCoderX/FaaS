from fastapi import FastAPI
from mpcsfaas.service import api

app = FastAPI(
    title="FaaS Platform",
    description="A serverless function execution service"
)

app.include_router(api.router)
