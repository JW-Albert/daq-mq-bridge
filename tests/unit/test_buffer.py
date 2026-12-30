import threading

from helpers import make_block

from daq_mq_bridge.buffer import BlockBuffer


def test_drops_oldest_when_full(caplog):
    buffer = BlockBuffer(2)
    for sequence in range(5):
        buffer.put(make_block(sequence))
    assert buffer.dropped == 3
    assert [buffer.get(0).sequence, buffer.get(0).sequence] == [3, 4]
    assert "buffer full" in caplog.text


def test_close_keeps_queued_blocks():
    buffer = BlockBuffer(2)
    buffer.put(make_block(0))
    buffer.close()
    assert not buffer.finished
    buffer.put(make_block(1))
    assert buffer.dropped == 1
    assert buffer.get(0).sequence == 0
    assert buffer.finished
    assert buffer.get(0) is None


def test_close_wakes_a_waiting_reader():
    buffer = BlockBuffer(1)
    results = []
    reader = threading.Thread(target=lambda: results.append(buffer.get(30)))
    reader.start()
    buffer.close()
    reader.join(5)
    assert results == [None]
