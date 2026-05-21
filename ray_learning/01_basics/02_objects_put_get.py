#!/usr/bin/env python3
"""
Ray 对象存储：ray.put() 和 ray.get()
第一性原理理解：Ray 使用分布式对象存储来管理数据
"""
import ray
import numpy as np


def main():
    ray.init()
    print("=" * 60)
    print("Ray 对象存储：ray.put() 和 ray.get()")
    print("=" * 60)
    print()

    # 1. ray.put() - 将数据存入对象存储
    print("1. ray.put() - 将数据存入对象存储")
    print("-" * 60)

    # 创建一个大数据对象
    big_data = np.random.rand(1000, 1000)
    print(f"创建 numpy 数组: shape={big_data.shape}, size={big_data.nbytes / 1024 / 1024:.2f} MB")

    # 使用 ray.put() 存入对象存储
    data_ref = ray.put(big_data)
    print(f"ray.put() 返回 ObjectRef: {data_ref}")
    print()

    # 2. ray.get() - 从对象存储获取数据
    print("2. ray.get() - 从对象存储获取数据")
    print("-" * 60)
    retrieved_data = ray.get(data_ref)
    print(f"ray.get() 成功获取数据")
    print(f"  数据类型: {type(retrieved_data)}")
    print(f"  数据形状: {retrieved_data.shape}")
    print()

    # 3. 在远程函数中使用对象引用
    print("3. 在远程函数中使用对象引用")
    print("-" * 60)

    @ray.remote
    def process_data(data, multiplier):
        """处理数据的远程函数"""
        return np.mean(data) * multiplier

    # 传递 ObjectRef 给远程函数
    # Ray 会自动处理数据传递（避免重复序列化）
    result_ref = process_data.remote(data_ref, 2.0)
    result = ray.get(result_ref)
    print(f"process_data.remote(data_ref, 2.0) = {result}")
    print()

    # 4. 多个对象引用
    print("4. 多个对象引用和批量获取")
    print("-" * 60)

    # 创建多个对象
    refs = []
    for i in range(3):
        data = np.array([i, i+1, i+2])
        ref = ray.put(data)
        refs.append(ref)
        print(f"ray.put([{i}, {i+1}, {i+2}]) = {ref}")

    # 批量获取
    all_data = ray.get(refs)
    print(f"\nray.get(refs) = {all_data}")
    print()

    # 5. 对象引用的传递链
    print("5. 对象引用的传递链")
    print("-" * 60)

    @ray.remote
    def step1(x):
        return x + 1

    @ray.remote
    def step2(y):
        return y * 2

    @ray.remote
    def step3(z):
        return z ** 2

    # 构建任务依赖链
    x_ref = ray.put(10)
    y_ref = step1.remote(x_ref)
    z_ref = step2.remote(y_ref)
    result_ref = step3.remote(z_ref)

    final_result = ray.get(result_ref)
    print(f"10 → (+1) → (*2) → (²) = {final_result}")
    print(f"验证: ((10 + 1) * 2) ** 2 = {((10 + 1) * 2) ** 2}")
    print()

    ray.shutdown()
    print("✓ 完成！")


if __name__ == "__main__":
    main()
