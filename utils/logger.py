import logging
import coloredlogs

HINT_LEVEL_NUM = 15
logging.addLevelName(HINT_LEVEL_NUM, "HINT")

def hint(self, message, *args, **kws):
    if self.isEnabledFor(HINT_LEVEL_NUM):
        self._log(HINT_LEVEL_NUM, message, args, **kws)
logging.Logger.hint = hint

def get_logger(name: str):
    """
    Инициализирует coloredlogs (если еще не инициализирован) 
    и возвращает настроенный логгер для конкретного модуля.
    """
    coloredlogs.install(
        level='DEBUG',
        fmt='%(asctime)s [%(levelname)s] %(filename)s:%(lineno)d - %(message)s',
        datefmt='%H:%M:%S',
        milliseconds=True,
        level_styles={
            'debug': {'color': 'green'},
            'hint': {'color': 'magenta'},
            'info': {'color': 'cyan'},
            'warning': {'color': 'yellow', 'bold': True},
            'error': {'color': 'red', 'bold': True},   
        }
    )
    
    return logging.getLogger(name)