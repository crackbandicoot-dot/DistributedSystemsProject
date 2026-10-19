from dispatcher import Dispatcher
from typing import Dict
import asyncio

async def main():
  await asyncio.sleep(1)
  print("Starting dispatcher...")
asyncio.run(main())