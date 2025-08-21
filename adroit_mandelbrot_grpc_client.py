import asyncio
import logging
import multiprocessing

from adroit_coding_challenge.server.adroit_grpc_server import AdroitServer
from adroit_coding_challenge.client.adroit_grpc_client import AdroitClient
from adroit_coding_challenge.protos import Mandelbrot_pb2
from adroit_coding_challenge.protos import Mandelbrot_pb2_grpc


class AdroitMandelbrotApiClient(AdroitClient):
    class Stubs:
        DataStreamingApi = Mandelbrot_pb2_grpc.MandelbrotGeneratorStub

    def compute_mandelbrot_point(
        self, request: Mandelbrot_pb2.ComputeMandelbrotPointRequest
    ) -> Mandelbrot_pb2.MandelbrotPoint:
        stub = self.Stubs.DataStreamingApi(self.channel)
        return stub.ComputeMandelbrotPoint(request)

    def generate_mandelbrot(
        self, request: Mandelbrot_pb2.GenerateMandelbrotRequest
    ) -> Mandelbrot_pb2.MandelbrotResults:
        stub = self.Stubs.DataStreamingApi(self.channel)
        return stub.GenerateMandelbrot(request)

    async def generate_mandelbrot_stream(self, request: Mandelbrot_pb2.GenerateMandelbrotRequest, results: list = None):
        queue = asyncio.Queue()

        # Function to gather results into a list
        async def callback(response):
            if results is not None:
                results.append(response)

        # Send request to queue
        writer_task = self.loop.create_task(
            self._mp_stream_writer(self.Stubs.DataStreamingApi, "GenerateMandelbrotStream", request, queue)
        )

        # Create consumer and gather results from the queue
        await self._queue_consumer(queue, callback)
        await writer_task


def compute_mandelbrot_point_example(
    client: AdroitMandelbrotApiClient = None,
    real: float = 0.0,
    imaginary: float = 0.0,
    max_iterations: int = 20,
) -> Mandelbrot_pb2.MandelbrotPoint:

    if client is None:
        client = AdroitClient()

    # Handle the request formation
    complex_number = Mandelbrot_pb2.ComplexNumber(real=str(real), imaginary=str(imaginary))
    request = Mandelbrot_pb2.ComputeMandelbrotPointRequest(max_iterations=max_iterations, point=complex_number)

    # Return the response data
    return client.compute_mandelbrot_point(request)


def generate_mandelbrot_example(
    client: AdroitMandelbrotApiClient = None,
    width: int = 40,  # corresponds to resolution.x
    height: int = 20,  # corresponds to resolution.y
    # first corner for a bounding box
    corner1_real: float = -0.25,
    corner1_imaginary: float = -0.25,
    # second corner for a bounding box
    corner2_real: float = 0.25,
    corner2_imaginary: float = 0.25,
    max_iterations: int = 20,
) -> Mandelbrot_pb2.MandelbrotResults:

    if client is None:
        client = AdroitClient()

    # Handle the request formation
    resolution = Mandelbrot_pb2.IntegerOrderedPair(x=width, y=height)
    corner1 = Mandelbrot_pb2.ComplexNumber(real=str(corner1_real), imaginary=str(corner1_imaginary))
    corner2 = Mandelbrot_pb2.ComplexNumber(real=str(corner2_real), imaginary=str(corner2_imaginary))
    bounding_box = Mandelbrot_pb2.BoundsDescriptor(
        bounding_box=Mandelbrot_pb2.BoundingBox(corner1=corner1, corner2=corner2)
    )

    request = Mandelbrot_pb2.GenerateMandelbrotRequest(
        resolution=resolution, bounds=bounding_box, max_iterations=max_iterations
    )

    # Return the response data
    return client.generate_mandelbrot(request)


def generate_mandelbrot_stream_example(
    client: AdroitMandelbrotApiClient = None,
    width: int = 40,  # corresponds to resolution.x
    height: int = 20,  # corresponds to resolution.y
    # first corner for a bounding box
    corner1_real: float = -0.25,
    corner1_imaginary: float = -0.25,
    # second corner for a bounding box
    corner2_real: float = 0.25,
    corner2_imaginary: float = 0.25,
    max_iterations: int = 20,
    run_for_seconds: int = 10,
) -> list[Mandelbrot_pb2.MandelbrotPixel]:

    if client is None:
        client = AdroitClient()

    # Handle the request formation
    resolution = Mandelbrot_pb2.IntegerOrderedPair(x=width, y=height)
    corner1 = Mandelbrot_pb2.ComplexNumber(real=str(corner1_real), imaginary=str(corner1_imaginary))
    corner2 = Mandelbrot_pb2.ComplexNumber(real=str(corner2_real), imaginary=str(corner2_imaginary))
    bounding_box = Mandelbrot_pb2.BoundsDescriptor(
        bounding_box=Mandelbrot_pb2.BoundingBox(corner1=corner1, corner2=corner2)
    )

    request = Mandelbrot_pb2.GenerateMandelbrotRequest(
        resolution=resolution, bounds=bounding_box, max_iterations=max_iterations
    )

    results = []

    # Helper function to request and return data from the queue
    async def run_stream():
        try:
            await client.generate_mandelbrot_stream(request, results=results)
        except asyncio.CancelledError:
            logging.info("Stream was cancelled.")

    # Handle asynchronous requests to queue
    loop = asyncio.get_event_loop()
    task = asyncio.ensure_future(run_stream())
    loop.call_later(run_for_seconds, task.cancel, ())
    loop.run_until_complete(task)


def run_examples():
    client = AdroitMandelbrotApiClient()
    compute_mandelbrot_point_example(client=client)
    generate_mandelbrot_example(client=client)
    generate_mandelbrot_stream_example(client=client)


# Nothing below here requires modification to complete this assessment.
def run_server(stop_after_seconds: int = 5):
    loop = asyncio.get_event_loop()
    server = AdroitServer("Example", port=50051, max_workers=10)
    loop.call_later(stop_after_seconds, server.stop)
    loop.run_until_complete(server.serve())


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logging.getLogger().info(f"Server initialization starting.")
    server_process = multiprocessing.Process(target=run_server)
    server_process.start()

    run_examples()

    server_process.join()
