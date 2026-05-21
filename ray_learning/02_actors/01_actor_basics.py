#!/usr/bin/env python3
"""
Ray Actors：有状态的远程服务
第一性原理理解：Actor 是一个有状态的工作进程，可以保持状态并提供远程方法调用
"""
import ray
import time


def main():
    ray.init()
    print("=" * 60)
    print("Ray Actors 基础")
    print("=" * 60)
    print()

    # 1. 定义一个 Actor 类
    print("1. 定义 Actor 类")
    print("-" * 60)

    @ray.remote
    class Counter:
        """一个简单的计数器 Actor"""

        def __init__(self, initial_value=0):
            self.value = initial_value
            print(f"Counter 初始化，初始值 = {self.value}")

        def increment(self, delta=1):
            """增加计数"""
            self.value += delta
            return self.value

        def get_value(self):
            """获取当前值"""
            return self.value

        def reset(self):
            """重置计数"""
            self.value = 0
            return self.value

    print("✓ 定义了 Counter Actor 类")
    print()

    # 2. 创建 Actor 实例
    print("2. 创建 Actor 实例")
    print("-" * 60)

    # 创建 Actor 使用 .remote()
    counter = Counter.remote(initial_value=10)
    print(f"✓ 创建 Counter Actor: {counter}")
    print()

    # 3. 调用 Actor 方法
    print("3. 调用 Actor 方法")
    print("-" * 60)

    # 调用方法也使用 .remote()，返回 ObjectRef
    ref1 = counter.increment.remote()
    print(f"counter.increment.remote() → ObjectRef: {ref1}")
    result1 = ray.get(ref1)
    print(f"ray.get() → {result1}")

    ref2 = counter.increment.remote(5)
    result2 = ray.get(ref2)
    print(f"counter.increment.remote(5) → {result2}")

    ref3 = counter.get_value.remote()
    result3 = ray.get(ref3)
    print(f"counter.get_value.remote() → {result3}")
    print()

    # 4. 状态保持演示
    print("4. Actor 状态保持")
    print("-" * 60)

    @ray.remote
    class ShoppingCart:
        """购物车 Actor"""

        def __init__(self):
            self.items = []

        def add_item(self, item):
            self.items.append(item)
            return len(self.items)

        def get_items(self):
            return self.items.copy()

        def clear(self):
            self.items = []
            return True

    # 创建购物车
    cart = ShoppingCart.remote()

    # 多次调用，状态保持
    print("添加商品:")
    for item in ["苹果", "香蕉", "橙子"]:
        count_ref = cart.add_item.remote(item)
        count = ray.get(count_ref)
        print(f"  添加 '{item}' → 共 {count} 件商品")

    items_ref = cart.get_items.remote()
    items = ray.get(items_ref)
    print(f"\n购物车内容: {items}")
    print()

    # 5. 多个独立的 Actor 实例
    print("5. 多个独立的 Actor 实例")
    print("-" * 60)

    # 创建两个独立的 Counter
    counter1 = Counter.remote(0)
    counter2 = Counter.remote(100)

    # 各自独立操作
    print("Counter1 操作:")
    ray.get(counter1.increment.remote())
    ray.get(counter1.increment.remote())
    print(f"  Counter1 值: {ray.get(counter1.get_value.remote())}")

    print("\nCounter2 操作:")
    ray.get(counter2.increment.remote(10))
    print(f"  Counter2 值: {ray.get(counter2.get_value.remote())}")
    print()

    # 6. Actor 方法链调用
    print("6. Actor 方法链调用")
    print("-" * 60)

    @ray.remote
    class Calculator:
        """计算器 Actor"""

        def __init__(self):
            self.result = 0

        def add(self, x):
            self.result += x
            return self

        def multiply(self, x):
            self.result *= x
            return self

        def get_result(self):
            return self.result

    calc = Calculator.remote()

    # 链式调用（注意：需要依次等待）
    calc.add.remote(5)
    calc.multiply.remote(3)
    calc.add.remote(2)
    final_result = ray.get(calc.get_result.remote())
    print(f"((0 + 5) * 3) + 2 = {final_result}")
    print()

    ray.shutdown()
    print("✓ 完成！")


if __name__ == "__main__":
    main()
