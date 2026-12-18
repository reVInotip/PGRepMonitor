import subprocess
from command_executor import CommandExecutor
from command_line_args.command_line_args import get_parser
from config.config import Config
from errors.base import AppError
from utils.logger import get_logger
import traceback

logger = get_logger(__name__)

def main():
    try:
        with open('config.json', 'r') as f:
            config: Config = Config.from_json(f.read())

        parser = get_parser()
        executor = CommandExecutor(config=config, parser=parser, engine_type="docker_local")

        executor_generator = executor.get_generator()

        while next(executor_generator):
            logger.info("Go to next command")

    except AppError as e:
        logger.error(e.message)
        if e.stderr:
            logger.debug(f"stderr:\n{e.stderr}")
        if e.hint:
            logger.hint(e.hint)
        exit(1)
    except subprocess.CalledProcessError as e:
        logger.error(f"Can not create containers: {e}")
        logger.hint("Check docker-compose.yml and the output of `docker compose up -d`.")
        exit(-2)
    except KeyboardInterrupt:
        exit(-3)
    except Exception:
        logger.error("Unexpected error during execution:\n"
                     f"{traceback.format_exc()}\n"
                     f"Stack trace:\n"
                     f"{'\n'.join(traceback.extract_stack().format())}")
        exit(-1)

if __name__ == '__main__':
    main()