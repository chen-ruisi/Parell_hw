import argparse
import os
import shutil
import tempfile
from array import array
from collections import deque
from multiprocessing import Pool, cpu_count
from pathlib import Path


UINT32_BYTES = 4

IO_BUFFER_SIZE = 65536


def open_input_file(file_name):

    return open(file_name, "rt", encoding="utf-8")


def write_numbers(file_object, numbers):

    numbers.tofile(file_object)


def unpack_numbers(data):

    numbers = array("I")
    numbers.frombytes(data)
    return numbers


def convert_text_to_binary(text_file, binary_file, buffer_size=IO_BUFFER_SIZE):

    text_file = Path(text_file)
    binary_file = Path(binary_file)
    binary_file.parent.mkdir(parents=True, exist_ok=True)

    total_count = 0
    buffer = array("I")

    with open_input_file(text_file) as source, open(binary_file, "wb") as output:
        for line in source:
            line = line.strip()

            # 空行直接跳过。正常数据里不会有空行，但这样写更方便。
            if not line:
                continue

            number = int(line)
            buffer.append(number)
            total_count += 1

            # 不要每读一个数字就写磁盘。
            # 攒够一批再写，可以减少磁盘写入次数。
            if len(buffer) >= buffer_size:
                write_numbers(output, buffer)
                buffer = array("I")

        # 文件末尾可能还剩不到 buffer_size 个数字，也要写出去。
        if buffer:
            write_numbers(output, buffer)

    return total_count


def sort_chunk(data, chunk_file):

    numbers = unpack_numbers(data)
    numbers = array("I", sorted(numbers))

    with open(chunk_file, "wb") as output:
        write_numbers(output, numbers)

    return chunk_file


def make_sorted_chunks(binary_file, max_numbers, temp_dir, process_count):
    binary_file = Path(binary_file)


    process_count = max(1, min(process_count, cpu_count() or 1))

    numbers_per_chunk = max(1, max_numbers // process_count)
    bytes_per_chunk = numbers_per_chunk * UINT32_BYTES

    chunk_files = []
    jobs = []
    chunk_index = 0

    with Pool(processes=process_count) as pool, open(binary_file, "rb") as source:
        while True:
            data = source.read(bytes_per_chunk)
            if not data:
                break

            chunk_file = Path(temp_dir) / f"chunk_{chunk_index:06d}.bin"

            job = pool.apply_async(sort_chunk, (data, chunk_file))
            jobs.append(job)
            chunk_index += 1

            if len(jobs) >= process_count:
                finished_file = jobs.pop(0).get()
                chunk_files.append(finished_file)

        while jobs:
            finished_file = jobs.pop(0).get()
            chunk_files.append(finished_file)

    return chunk_files


def read_numbers(binary_file, buffer_size=IO_BUFFER_SIZE):
    with open(binary_file, "rb") as source:
        while True:
            data = source.read(buffer_size * UINT32_BYTES)
            if not data:
                break

            numbers = unpack_numbers(data)
            for number in numbers:
                yield number


def flush_buffer(output, buffer):

    if buffer:
        write_numbers(output, buffer)
        del buffer[:]


def merge_sorted_files(first_file, second_file, output_file, buffer_size=IO_BUFFER_SIZE):

    left_numbers = read_numbers(first_file, buffer_size)
    right_numbers = read_numbers(second_file, buffer_size)

    try:
        left_value = next(left_numbers)
        left_has_value = True
    except StopIteration:
        left_has_value = False

    try:
        right_value = next(right_numbers)
        right_has_value = True
    except StopIteration:
        right_has_value = False

    output_buffer = array("I")

    with open(output_file, "wb") as output:
        while left_has_value and right_has_value:
            if left_value <= right_value:
                output_buffer.append(left_value)

                try:
                    left_value = next(left_numbers)
                except StopIteration:
                    left_has_value = False
            else:
                output_buffer.append(right_value)

                try:
                    right_value = next(right_numbers)
                except StopIteration:
                    right_has_value = False

            if len(output_buffer) >= buffer_size:
                flush_buffer(output, output_buffer)

        while left_has_value:
            output_buffer.append(left_value)

            try:
                left_value = next(left_numbers)
            except StopIteration:
                left_has_value = False

            if len(output_buffer) >= buffer_size:
                flush_buffer(output, output_buffer)

        while right_has_value:
            output_buffer.append(right_value)

            try:
                right_value = next(right_numbers)
            except StopIteration:
                right_has_value = False

            if len(output_buffer) >= buffer_size:
                flush_buffer(output, output_buffer)

        flush_buffer(output, output_buffer)


def merge_job(first_file, second_file, merged_file):
    merge_sorted_files(first_file, second_file, merged_file)
    return first_file, second_file, merged_file


def merge_all_files(sorted_files, output_file, temp_dir, process_count):
    file_queue = deque(Path(file_name) for file_name in sorted_files)
    output_file = Path(output_file)

    if not file_queue:
        output_file.touch()
        return output_file

    process_count = max(1, min(process_count, cpu_count() or 1))
    running_jobs = []
    merge_number = 0

    with Pool(processes=process_count) as pool:
        while len(file_queue) + len(running_jobs) > 1:
            while len(file_queue) >= 2 and len(running_jobs) < process_count:
                first_file = file_queue.popleft()
                second_file = file_queue.popleft()
                merged_file = Path(temp_dir) / f"merge_{merge_number:06d}.bin"
                merge_number += 1

                job = pool.apply_async(merge_job, (first_file, second_file, merged_file))
                running_jobs.append(job)


            if running_jobs:
                first_file, second_file, merged_file = running_jobs.pop(0).get()

                os.remove(first_file)
                os.remove(second_file)

                file_queue.append(Path(merged_file))

    output_file.parent.mkdir(parents=True, exist_ok=True)
    os.replace(file_queue.popleft(), output_file)
    return output_file


def external_sort(binary_file, output_file, max_numbers, process_count=None):
    binary_file = Path(binary_file)
    output_file = Path(output_file)
    process_count = process_count or (cpu_count() or 1)

    temp_dir = tempfile.mkdtemp(prefix=".external_sort_", dir=binary_file.parent)

    try:
        sorted_files = make_sorted_chunks(
            binary_file=binary_file,
            max_numbers=max_numbers,
            temp_dir=temp_dir,
            process_count=process_count,
        )

        return merge_all_files(
            sorted_files=sorted_files,
            output_file=output_file,
            temp_dir=temp_dir,
            process_count=process_count,
        )
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def build_parser():
    parser = argparse.ArgumentParser(description="External merge sort for uint32 binary files.")
    parser.add_argument("input_file", help="输入文本文件名，压缩包需要先解压成 .txt。")
    parser.add_argument(
        "max_numbers",
        type=int,
        help="允许同时加载到内存中的整数数量。",
    )
    return parser


def sort_file(input_file, max_numbers, process_count=None):
    input_file = Path(input_file)
    output_file = input_file.with_name(f"{input_file.stem}_sorted.bin")
    temp_dir = tempfile.mkdtemp(prefix=".text_to_binary_", dir=input_file.parent)
    binary_file = Path(temp_dir) / "input.bin"

    try:
        total = convert_text_to_binary(input_file, binary_file)
        print(f"转换完成：{total} 个数字")

        result = external_sort(
            binary_file=binary_file,
            output_file=output_file,
            max_numbers=max_numbers,
            process_count=process_count,
        )
        return result
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def main():
    parser = build_parser()
    args = parser.parse_args()

    result = sort_file(
        input_file=args.input_file,
        max_numbers=args.max_numbers,
    )
    print(f"排序完成：{result}")


if __name__ == "__main__":
    main()
