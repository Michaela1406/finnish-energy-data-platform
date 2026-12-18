import logging

LOGGING = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
ERROR_LOGGING = "%(asctime)s | %(levelname)s | %(message)s"

def get_logger(name: str, formatter: str = LOGGING) -> logging.Logger:
    """Create and configure a project logger."""
    
    logger = logging.getLogger(name)
    
    if not logger.handlers:
        handler = logging.StreamHandler()

        formatter = logging.Formatter(
            formatter if formatter is not None else LOGGING
        )

        handler.setFormatter(formatter)
        logger.addHandler(handler)
            
        logger.setLevel(logging.INFO)

    return logger