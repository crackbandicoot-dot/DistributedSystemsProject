import logging

class ColoredFormatter(logging.Formatter):
    COLORS = {
        'WARNING': '\033[33m',   # Yellow
        'INFO': '\033[32m',      # Green
        'DEBUG': '\033[36m',     # Cyan
        'ERROR': '\033[31m',     # Red
        'CRITICAL': '\033[1;31m' # Bold Red
    }
    RESET = '\033[0m'

    def format(self, record):
        color = self.COLORS.get(record.levelname, '')
        # Formats the string: Severity (colored) -> Message -> Date
        fmt = f"{color}%(levelname)s{self.RESET} - %(message)s - %(asctime)s"
        formatter = logging.Formatter(fmt, datefmt='%Y-%m-%d %H:%M:%S')
        return formatter.format(record)