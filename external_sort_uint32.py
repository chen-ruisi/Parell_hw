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

            # 不让任务无限堆积。
            # 如果已经有 process_count 个任务在排队，就等最早的一个完成。
            if len(jobs) >= process_count:
                finished_file = jobs.pop(0).get()
                chunk_files.append(finished_file)

        # 文件读完后，还要等待剩下的排序任务全部完成。
        while jobs:
            finished_file = jobs.pop(0).get()
            chunk_files.append(finished_file)

    return chunk_files


def read_numbers(binary_file, buffer_size=IO_BUFFER_SIZE):
    """
    从二进制文件里一个一个产生整数。

    注意：这里不是一次性把整个文件读进内存。

    它每次只读 buffer_size 个整数，然后用 yield 一个一个返回。
    这就是外部排序能处理大文件的关键。
    """
    with open(binary_file, "rb") as source:
        while True:
            data = source.read(buffer_size * UINT32_BYTES)
            if not data:
                break

            numbers = unpack_numbers(data)
            for number in numbers:
                yield number


def flush_buffer(output, buffer):
    """
    把输出缓冲区写进文件，然后清空缓冲区。
    """
    if buffer:
        write_numbers(output, buffer)
        del buffer[:]


def merge_sorted_files(first_file, second_file, output_file, buffer_size=IO_BUFFER_SIZE):
    """
    第三步：合并两个已经有序的二进制文件。

    假设：

    first_file  里面是：1 4 9
    second_file 里面是：2 3 8

    合并结果就是：

    1 2 3 4 8 9

    这个函数不会把两个文件全部读进内存。
    它只分别拿到两个文件的“当前数字”，比较谁更小，把小的写入输出文件。
    """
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
        # 两个文件都还有数字时，就比较当前数字。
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

        # 如果左边文件还有剩余数字，直接全部写到结果后面。
        # 因为左边文件本身已经是有序的。
        while left_has_value:
            output_buffer.append(left_value)

            try:
                left_value = next(left_numbers)
            except StopIteration:
                left_has_value = False

            if len(output_buffer) >= buffer_size:
                flush_buffer(output, output_buffer)

        # 如果右边文件还有剩余数字，也直接全部写到结果后面。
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
    """
    合并阶段的子进程函数。

    子进程只做一件事：

        把 first_file 和 second_file 合并成 merged_file

    它不负责删除旧文件，也不负责决定下一步合并谁。
    这些调度工作都留给主进程做，代码会更容易理解。
    """
    merge_sorted_files(first_file, second_file, merged_file)
    return first_file, second_file, merged_file


def merge_all_files(sorted_files, output_file, temp_dir, process_count):
    """
    第四步：使用队列合并所有有序临时文件。

    假设一开始有：

    chunk_0 chunk_1 chunk_2 chunk_3 chunk_4

    我们先把它们都放进队列：

    queue = [chunk_0, chunk_1, chunk_2, chunk_3, chunk_4]

    然后不断做下面这件事：

    1. 从队列头部取出两个文件
    2. 开一个子进程合并这两个文件
    3. 合并完成后，把新文件再放回队列尾部

    例如：

    取出 chunk_0 和 chunk_1，合并成 merge_0
    再把 merge_0 放回队列

    这样队列里的文件会越来越少，最后只剩一个文件。
    这一个文件就是最终排序结果。

    注意：

    队列里暂时只有 1 个文件时，不能马上结束。
    因为可能还有子进程正在合并，稍后还会产生新文件。

    所以真正结束的条件是：

        队列里只剩 1 个文件，并且没有正在运行的合并任务。
    """
    file_queue = deque(Path(file_name) for file_name in sorted_files)
    output_file = Path(output_file)

    if not file_queue:
        output_file.touch()
        return output_file

    process_count = max(1, min(process_count, cpu_count() or 1))
    running_jobs = []
    merge_number = 0

    with Pool(processes=process_count) as pool:
        # 只要还没有得到唯一的最终文件，就继续调度合并任务。
        while len(file_queue) + len(running_jobs) > 1:
            # 如果队列里至少有两个文件，并且还有空闲进程，
            # 就取出两个文件，交给子进程合并。
            while len(file_queue) >= 2 and len(running_jobs) < process_count:
                first_file = file_queue.popleft()
                second_file = file_queue.popleft()
                merged_file = Path(temp_dir) / f"merge_{merge_number:06d}.bin"
                merge_number += 1

                job = pool.apply_async(merge_job, (first_file, second_file, merged_file))
                running_jobs.append(job)

            # 等待一个已经提交的合并任务完成。
            # 它完成后，新生成的文件要重新放回队列。
            if running_jobs:
                first_file, second_file, merged_file = running_jobs.pop(0).get()

                os.remove(first_file)
                os.remove(second_file)

                file_queue.append(Path(merged_file))

    output_file.parent.mkdir(parents=True, exist_ok=True)
    os.replace(file_queue.popleft(), output_file)
    return output_file


def external_sort(binary_file, output_file, max_numbers, process_count=None):
    """
    对一个二进制 uint32 文件做外部归并排序。

    这是排序主函数，整体流程是：

    1. 创建临时目录
    2. 分块并行排序，得到很多有序临时文件
    3. 把有序临时文件放进队列，用多进程合并，直到剩一个文件
    4. 删除临时目录
    """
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
    """
    命令行参数。

    按老师要求，程序接收两个主要参数：

    1. input_file：输入文件名
    2. max_numbers：允许同时加载到内存中的整数数量

    例如：

        python3 external_sort_uint32.py "random_numbers 3.txt" 10000000
    """
    parser = argparse.ArgumentParser(description="External merge sort for uint32 binary files.")
    parser.add_argument("input_file", help="输入文本文件名，压缩包需要先解压成 .txt。")
    parser.add_argument(
        "max_numbers",
        type=int,
        help="允许同时加载到内存中的整数数量。",
    )
    return parser


def sort_file(input_file, max_numbers, process_count=None):
    """
    排序一个文本数字文件。

    老师的题目要求排序二进制 32 位整数文件。
    但老师给我们的数据先是文本数字，所以程序内部会做一次转换：

        文本文件 -> 临时二进制文件 -> 外部归并排序

    这个临时二进制文件只用于排序过程，排序完成后会被删除。
    最后只留下排序结果文件。
    """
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
