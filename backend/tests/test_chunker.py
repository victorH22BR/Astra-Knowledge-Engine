import pytest

from app.services.chunker import Chunker


def test_chunker_is_deterministic_and_offsets_match_content():
    content = (
        "# Install\n\n"
        "Linux setup requires a careful first step. "
        "Then validate the configuration. "
        "Finally restart the service.\n\n"
        "## Docker\n\n"
        "Use the documented container command and check its output."
    )
    chunker = Chunker(chunk_size=55, chunk_overlap=10)

    chunks = chunker.chunk(content)

    assert chunks == chunker.chunk(content)
    assert chunks
    assert all(chunk.text == content[chunk.start_offset : chunk.end_offset] for chunk in chunks)
    assert all(0 < chunk.char_count <= 55 for chunk in chunks)
    assert all(chunk.char_count == len(chunk.text) for chunk in chunks)
    assert all(chunk.token_estimate > 0 for chunk in chunks)
    assert [chunk.chunk_index for chunk in chunks] == list(range(len(chunks)))
    assert any(chunk.heading_path == "Install" for chunk in chunks)
    assert any(chunk.heading_path == "Install > Docker" for chunk in chunks)
    assert [chunk.start_offset for chunk in chunks] == sorted(
        chunk.start_offset for chunk in chunks
    )


def test_short_document_produces_one_chunk_and_empty_input_produces_none():
    assert len(Chunker(chunk_size=100, chunk_overlap=0).chunk("Short text")) == 1
    assert Chunker().chunk(" \n\t ") == []


def test_fenced_code_is_not_split_unless_the_code_block_exceeds_size():
    code = "```python\nprint('ok')\n  preserve indent\n```"
    short_chunks = Chunker(chunk_size=80, chunk_overlap=0).chunk(
        f"## Example\n\n{code}\n\nAfter code."
    )
    code_chunks = [chunk for chunk in short_chunks if "print('ok')" in chunk.text]
    assert len(code_chunks) == 1
    assert code in code_chunks[0].text

    long_code = "```\n" + "\n".join(f"line {index}" for index in range(20)) + "\n```"
    split_chunks = Chunker(chunk_size=25, chunk_overlap=0).chunk(long_code)
    assert len(split_chunks) > 1
    assert all(chunk.char_count <= 25 for chunk in split_chunks)
    assert "".join(chunk.text for chunk in split_chunks) == long_code


@pytest.mark.parametrize(
    ("size", "overlap"),
    [(0, 0), (10, -1), (10, 10)],
)
def test_rejects_invalid_chunk_settings(size, overlap):
    with pytest.raises(ValueError):
        Chunker(chunk_size=size, chunk_overlap=overlap)
