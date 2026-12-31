"""LLM reply parsing: JSON with prose around it. Run: python tests/test_llm_reply.py"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from universal_scraper import parse_llm_json  # noqa: E402


def test_plain_and_fenced():
    assert parse_llm_json('{"events": []}') == ({'events': []}, '')
    assert parse_llm_json('```json\n{"events": [{"name": "A"}]}\n```') == ({'events': [{'name': 'A'}]}, '')


def test_prose_around_json_is_the_note():
    obj, note = parse_llm_json('Here are the events:\n{"events": [{"name": "A"}]}\nNote: dates shown without a year.')
    assert obj == {'events': [{'name': 'A'}]}
    assert note == 'Here are the events: Note: dates shown without a year.'


def test_prose_only_and_cut_off_raise():
    for text in ('The page only shows a loading message, so there are no events.', '{"events": [{"name": "A"'):
        try:
            parse_llm_json(text)
        except json.JSONDecodeError:
            continue
        raise AssertionError(text)


if __name__ == '__main__':
    for name, fn in list(globals().items()):
        if name.startswith('test_'):
            fn()
            print('ok', name)
