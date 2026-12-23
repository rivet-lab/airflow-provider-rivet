"""Throw-away: a test added to see the mutant cache keep what an earlier run killed."""


def test_added_only_to_try_the_mutant_cache() -> None:
    assert 1 + 1 == 2


def test_added_again_to_try_the_mutant_cache() -> None:
    assert 2 + 2 == 4


def test_added_a_third_time_to_try_the_mutant_cache() -> None:
    assert 3 + 3 == 6


def test_added_a_fourth_time_to_try_the_mutant_cache() -> None:
    assert 4 + 4 == 8
