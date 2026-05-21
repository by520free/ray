#!/usr/bin/env python3
"""
Ray 基础入门：Hello World
第一性原理理解：Ray 是一个分布式计算框架，让我们从最简单的例子开始
"""
import ray


def main():
    # 步骤1：初始化 Ray
    # 这会启动一个本地 Ray 集群（如果没有连接到现有集群）
    print("=" * 60)
    print("步骤1：初始化 Ray 集群")
    print("=" * 60)
    ray.init()
    print(f"✓ Ray 已初始化！")
    print(f"  - 可用资源: {ray.available_resources()}")
    print(f"  - 集群资源: {ray.cluster_resources()}")
    print()

    # 步骤2：定义一个普通的 Python 函数
    def regular_function(x):
        """普通的 Python 函数"""
        return x * x

    # 步骤3：将函数转换为 Ray 远程函数
    @ray.remote
    def remote_function(x):
        """
        Ray 远程函数：使用 @ray.remote 装饰器
        调用时会返回一个 ObjectRef（未来对象）
        """
        return x * x

    print("=" * 60)
    print("步骤2-3：比较普通函数 vs Ray 远程函数")
    print("=" * 60)

    # 调用普通函数
    print("调用普通函数:")
    result_regular = regular_function(5)
    print(f"  regular_function(5) = {result_regular}")
    print()

    # 调用 Ray 远程函数
    print("调用 Ray 远程函数:")
    result_ref = remote_function.remote(5)
    print(f"  remote_function.remote(5) 返回 ObjectRef: {result_ref}")

    # 步骤4：获取结果 - 使用 ray.get()
    print("使用 ray.get() 获取结果:")
    result_ray = ray.get(result_ref)
    print(f"  ray.get({result_ref}) = {result_ray}")
    print()

    # 步骤5：并行执行多个远程函数
    print("=" * 60)
    print("步骤4-5：并行执行多个任务")
    print("=" * 60)

    # 启动5个并行任务
    refs = [remote_function.remote(i) for i in range(5)]
    print(f"已启动 5 个并行任务，返回 ObjectRef 列表:")
    for i, ref in enumerate(refs):
        print(f"  任务 {i}: {ref}")

    # 获取所有结果
    results = ray.get(refs)
    print(f"\n所有结果: {results}")
    print()

    # 步骤6：清理
    print("=" * 60)
    print("步骤6：关闭 Ray")
    print("=" * 60)
    ray.shutdown()
    print("✓ Ray 已关闭")


if __name__ == "__main__":
    main()
