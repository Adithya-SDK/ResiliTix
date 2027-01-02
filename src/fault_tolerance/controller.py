"""Validated fault controls for the local demo cluster."""

import math

from src.common.constants import NODE_IDS


class FaultController:
    def __init__(self, rules):
        self.rules = rules

    @staticmethod
    def _validate_node(node):
        if not isinstance(node, str) or node not in NODE_IDS:
            raise ValueError("Unknown node ID")

    def _validate_pair(self, src, dst):
        self._validate_node(src)
        self._validate_node(dst)

        if src == dst:
            raise ValueError("Source and destination must differ")

    @staticmethod
    def _validate_number(value):
        if type(value) not in (int, float):
            raise ValueError("Expected a numeric value")

        if not math.isfinite(value):
            raise ValueError("Value must be finite")

    def block(self, src, dst):
        self._validate_pair(src, dst)
        self.rules.block(src, dst)

    def partition(self, group_a, group_b):
        for group in (group_a, group_b):
            if not isinstance(group, (list, tuple)) or not group:
                raise ValueError("Expected a non-empty node group")

            for node in group:
                self._validate_node(node)

            if len(group) != len(set(group)):
                raise ValueError("Duplicate node in group")

        a, b = set(group_a), set(group_b)

        if a & b:
            raise ValueError("Partition groups must not overlap")

        if a | b != set(NODE_IDS):
            raise ValueError("Partition must include all nodes")

        self.rules.partition(group_a, group_b)

    def drop(self, src, dst, probability):
        self._validate_pair(src, dst)
        self._validate_number(probability)

        if not 0 <= probability <= 1:
            raise ValueError("Probability must be between 0 and 1")

        self.rules.drop(src, dst, probability)

    def delay(self, src, dst, seconds):
        self._validate_pair(src, dst)
        self._validate_number(seconds)

        if seconds < 0:
            raise ValueError("Delay must be non-negative")

        self.rules.delay(src, dst, seconds)

    def heal(self):
        self.rules.heal()

    def status(self):
        return self.rules.snapshot()
