"""Evaluation harness (BUILD_SPEC section 15).

Ground truth (scenario keys, `injected.jsonl`, `ground_truth.csv`) is read here and
nowhere else: nothing in this package is imported by `pipeline/`, and the copilot never
sees what it is scored against.
"""
