import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI
from controller.database import init_db
from controller.metadata_routes import router as metadata_router
from controller.cluster_routes import router as cluster_router
from controller.dashboard_routes import router as dashboard_router
from controller.failure_manager import failure_detector_loop
from controller.write_manager import garbage_collector_loop


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    detector_task = asyncio.create_task(failure_detector_loop())
    cleanup_task = asyncio.create_task(garbage_collector_loop())
    try:
        yield
    finally:
        detector_task.cancel()
        cleanup_task.cancel()
        await asyncio.gather(detector_task, cleanup_task, return_exceptions=True)


app = FastAPI(
    title="DFS Controller & Metadata Node",
    description="Plano de Controle do Sistema Distribuído de Armazenamento (UFS)",
    lifespan=lifespan,
)

app.include_router(dashboard_router)
app.include_router(metadata_router)
app.include_router(cluster_router)
