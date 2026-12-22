import os


# Minimum model inference delay in seconds
# Default: 100 milliseconds
MODEL_DELAY_MIN_S = float(
    os.getenv("MODEL_DELAY_MIN_S", "0.1")
)

# Maximum model inference delay in seconds
# Default: 6 seconds
MODEL_DELAY_MAX_S = float(
    os.getenv("MODEL_DELAY_MAX_S", "6.0")
)

# Probability of a simulated model failure
# Default: 0, meaning no artificial failures
MODEL_FAILURE_RATE = float(
    os.getenv("MODEL_FAILURE_RATE", "0.0")
)

# Maximum allowed model execution time in seconds
# Default: 3 seconds
MODEL_TIMEOUT_S = float(
    os.getenv("MODEL_TIMEOUT_S", "3.0")
)

# Set to zero for the unbounded benchmark baseline.
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "32"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
MODEL_CACHE_ENABLED = os.getenv("MODEL_CACHE_ENABLED", "1") != "0"

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")
DB_POOL_MIN_SIZE = int(os.getenv("DB_POOL_MIN_SIZE", "0"))
DB_POOL_MAX_SIZE = int(os.getenv("DB_POOL_MAX_SIZE", "10"))
DB_ACQUIRE_TIMEOUT_S = float(os.getenv("DB_ACQUIRE_TIMEOUT_S", "0.2"))
DB_CONNECT_TIMEOUT_S = float(os.getenv("DB_CONNECT_TIMEOUT_S", "3"))
DB_COMMAND_TIMEOUT_S = float(os.getenv("DB_COMMAND_TIMEOUT_S", "2"))
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
REDIS_TIMEOUT_S = float(os.getenv("REDIS_TIMEOUT_S", "0.15"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
