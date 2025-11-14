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