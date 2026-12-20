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
