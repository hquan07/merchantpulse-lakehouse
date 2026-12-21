"""Small CPU Dense Autoencoder with chronological validation early stopping."""

from __future__ import annotations

import copy
import time

import numpy as np
from sklearn.neural_network import MLPRegressor


def fit(train, validation, seed=42, max_epochs=80, patience=8):
    start = time.monotonic()
    model = MLPRegressor(
        hidden_layer_sizes=(16, 4, 16),
        activation="relu",
        solver="adam",
        batch_size=128,
        learning_rate_init=0.001,
        random_state=seed,
        shuffle=False,
        max_iter=1,
    )
    best = None
    best_loss = float("inf")
    wait = 0
    curve = []
    for _epoch in range(max_epochs):
        model.partial_fit(train, train)
        loss = float(np.mean((model.predict(validation) - validation) ** 2))
        if not np.isfinite(loss):
            raise ValueError("Autoencoder validation loss is non-finite")
        curve.append(loss)
        if loss < best_loss - 1e-6:
            best_loss = loss
            best = copy.deepcopy(model)
            wait = 0
        else:
            wait += 1
            if wait >= patience:
                break
    inference = time.monotonic()
    best.predict(validation)
    return best, dict(
        seed=seed,
        architecture=[train.shape[1], 16, 4, 16, train.shape[1]],
        epochs=len(curve),
        best_validation_loss=best_loss,
        validation_curve=curve,
        train_seconds=inference - start,
        validation_inference_seconds=time.monotonic() - inference,
        early_stopping="chronological_validation_loss",
        patience=patience,
        holdout_used_for_training=False,
    )
