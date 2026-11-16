"""UDP echo on [::]:1884 for verification check 4 (plan §2.5).

Prints every datagram it receives and sends it back unchanged.
Placeholder until the MQTT-SN broker takes over port 1884.

    python fog/udp_echo.py [port]
"""
import asyncio
import sys
from datetime import datetime


class Echo(asyncio.DatagramProtocol):
    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        ts = datetime.now().isoformat(timespec="milliseconds")
        print(f"{ts} rx from [{addr[0]}]:{addr[1]} {len(data)} B: {data!r}", flush=True)
        self.transport.sendto(data, addr)


async def main(port: int) -> None:
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(Echo, local_addr=("::", port))
    print(f"udp_echo listening on [::]:{port}", flush=True)
    await asyncio.Event().wait()  # run forever


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 1884))
