from pathlib import Path
from dotenv import load_dotenv
load_dotenv()
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from core.config import settings
from core.database import initialize_database
from routers.api import router
from routers.strategy import router as strategy_router
from routers.market import router as market_router
from services.fyers_connection import router as fyers_router
BASE=Path(__file__).resolve().parent
initialize_database()
app=FastAPI(title='TradingPartner v21.9',version='21.9.0',description='Local-first paper-only trading governance dashboard with optional read-only FYERS market data.')

@app.on_event('startup')
def start_paper_guardian():
    from services.paper_guardian_worker import start_guardian_worker
    start_guardian_worker()

@app.on_event('shutdown')
def stop_paper_guardian():
    from services.paper_guardian_worker import stop_guardian_worker
    stop_guardian_worker()
app.include_router(router,prefix='/api')
app.include_router(strategy_router,prefix='/api/strategy',tags=['Strategy Research'])
app.include_router(market_router,prefix='/api',tags=['NSE Market Intelligence'])
app.include_router(fyers_router,prefix='/api/fyers',tags=['FYERS'])
app.mount('/static',StaticFiles(directory=BASE/'static'),name='static')
@app.get('/',include_in_schema=False)
def home():return FileResponse(BASE/'static'/'index.html')
@app.get('/healthz')
def healthz():return {'status':'ok','mode':settings.app_env,'paper_only':True,'live_orders_enabled':False}
