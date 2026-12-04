import os
from dataclasses import dataclass
from pathlib import Path
@dataclass(frozen=True)
class Settings:
    app_env:str=os.getenv('APP_ENV','LOCAL_DEV_ONLY')
    host:str=os.getenv('APP_HOST','127.0.0.1')
    port:int=int(os.getenv('APP_PORT','8501'))
    database_path:str=os.getenv('DATABASE_PATH','data/tradingpartner.db')
    paper_only:bool=os.getenv('PAPER_ONLY','true').lower()=='true'
    live_orders_enabled:bool=False
    def validate(self):
        if self.app_env!='LOCAL_DEV_ONLY' or not self.paper_only or self.live_orders_enabled: raise RuntimeError('LOCAL_DEV_ONLY / PAPER mode required')
        if self.host not in {'127.0.0.1','localhost'}: raise RuntimeError('Loopback binding required')
        Path(self.database_path).parent.mkdir(parents=True,exist_ok=True)
settings=Settings(); settings.validate()
