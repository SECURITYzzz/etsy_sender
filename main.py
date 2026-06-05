import asyncio
import os
import sys

from loguru import logger

from etsy_sender import EtsySender
from utils import create_resource_in_executable_dir
from settings import get_settings

if sys.platform.startswith('win') and sys.version_info >= (3, 8):
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

log_folder = "logs"
os.makedirs(log_folder, exist_ok=True)
logger.add(
    os.path.join(log_folder, "file_{time}.log"),
    rotation="10 MB",
    retention="10 days",
    compression="zip",
    level="DEBUG",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level} | {message}"
)

async def main() -> None:
    config_dir = 'config'
    config_is_empty = bool(os.listdir(create_resource_in_executable_dir(config_dir, is_folder=True)))
    settings = get_settings(config_dir)
    if config_is_empty:
        logger.info("You need to fill out the config.")
        return

    try:
        sender = EtsySender(settings)
        await sender.mainloop()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
    finally:
        logger.info("Program finished.")


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
    except Exception as ex:
        logger.error(f"Unhandled exception: {ex}")
