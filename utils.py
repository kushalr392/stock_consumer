import numpy as np

def calculate_moving_average(prices, window=5):
    """
    Calculates the moving average of a list of prices.
    """
    if len(prices) < window:
        return None
    return np.mean(prices[-window:])

def calculate_volatility(prices, window=10):
    """
    Calculates the volatility of a list of prices.
    """
    if len(prices) < window:
        return None
    return np.std(prices[-window:])

def calculate_vwap(prices, volumes):
    """
    Calculates the Volume Weighted Average Price (VWAP).
    """
    if not prices or not volumes or len(prices) != len(volumes):
        return None

    total_value = sum(p * v for p, v in zip(prices, volumes))
    total_volume = sum(volumes)

    if total_volume == 0:
        return None

    return total_value / total_volume