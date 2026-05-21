#!/usr/bin/env python3
"""
Ray 并行任务：性能对比
第一性原理理解：利用多核心 CPU 并行执行任务，提升性能
"""
import ray
import time
import math
from typing import List


def main():
    ray.init()
    print("=" * 60)
    print("Ray 并行任务：性能对比")
    print("=" * 60)
    print()

    # 1. 定义一个计算密集型函数
    print("1. 定义计算密集型函数")
    print("-" * 60)

    def is_prime(n: int) -> bool:
        """判断一个数是否为质数（计算密集型）"""
        if n < 2:
            return False
        if n == 2:
            return True
        if n % 2 == 0:
            return False
        for i in range(3, int(math.isqrt(n)) + 1, 2):
            if n % i == 0:
                return False
        return True

    def count_primes_serial(numbers: List[int]) -> int:
        """串行计算质数数量"""
        count = 0
        for n in numbers:
            if is_prime(n):
                count += 1
        return count

    @ray.remote
    def count_primes_chunk(numbers: List[int]) -> int:
        """并行计算质数数量（分块处理）"""
        count = 0
        for n in numbers:
            if is_prime(n):
                count += 1
        return count

    print("✓ 定义了质数判断函数")
    print()

    # 2. 生成测试数据
    print("2. 生成测试数据")
    print("-" * 60)

    # 生成一些大数来测试
    test_numbers = [10**7 + i for i in range(1, 101)]  # 100个大数
    print(f"测试数据: {len(test_numbers)} 个数字（范围: {test_numbers[0]} - {test_numbers[-1]}）")
    print()

    # 3. 串行执行
    print("3. 串行执行")
    print("-" * 60)

    start_time = time.time()
    serial_result = count_primes_serial(test_numbers)
    serial_time = time.time() - start_time

    print(f"✓ 串行完成")
    print(f"  质数数量: {serial_result}")
    print(f"  耗时: {serial_time:.4f} 秒")
    print()

    # 4. Ray 并行执行
    print("4. Ray 并行执行")
    print("-" * 60)

    # 将数据分成多个块
    num_chunks = 4
    chunk_size = len(test_numbers) // num_chunks
    chunks = [test_numbers[i:i+chunk_size] for i in range(0, len(test_numbers), chunk_size)]

    print(f"数据分块: {num_chunks} 块，每块 {chunk_size} 个数字")

    start_time = time.time()

    # 启动并行任务
    refs = [count_primes_chunk.remote(chunk) for chunk in chunks]
    print(f"已启动 {len(refs)} 个并行任务")

    # 获取结果
    parallel_results = ray.get(refs)
    parallel_result = sum(parallel_results)
    parallel_time = time.time() - start_time

    print(f"✓ 并行完成")
    print(f"  质数数量: {parallel_result}")
    print(f"  耗时: {parallel_time:.4f} 秒")
    print()

    # 5. 性能对比
    print("5. 性能对比")
    print("-" * 60)
    print(f"串行耗时: {serial_time:.4f} 秒")
    print(f"并行耗时: {parallel_time:.4f} 秒")
    speedup = serial_time / parallel_time if parallel_time > 0 else float('inf')
    print(f"加速比: {speedup:.2f}x")
    print()

    # 6. 另一个例子：并行映射
    print("6. 并行映射（Map 模式）")
    print("-" * 60)

    @ray.remote
    def square(x):
        return x * x

    # 并行计算平方
    inputs = list(range(10))
    refs = [square.remote(x) for x in inputs]
    outputs = ray.get(refs)

    print(f"输入: {inputs}")
    print(f"输出: {outputs}")
    print()

    # 7. 使用 ray.wait() 处理部分完成的任务
    print("7. 使用 ray.wait() 处理部分完成的任务")
    print("-" * 60)

    @ray.remote
    def slow_task(x):
        time.sleep(0.1 * x)  # 不同的执行时间
        return x * x

    # 启动多个任务
    refs = [slow_task.remote(i) for i in range(5)]
    remaining_refs = refs.copy()
    results = []

    while remaining_refs:
        # 等待至少一个任务完成
        done_refs, remaining_refs = ray.wait(remaining_refs, num_returns=1)
        # 获取完成的结果
        result = ray.get(done_refs[0])
        results.append(result)
        print(f"  完成任务，结果: {result}，剩余: {len(remaining_refs)}")

    print(f"所有结果: {results}")
    print()

    ray.shutdown()
    print("✓ 完成！")


if __name__ == "__main__":
    main()
