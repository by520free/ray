# Ray 框架从 0 到 1 学习指南

基于第一性原理，系统化学习 Ray 分布式计算框架。

## 目录结构

```
ray_learning/
├── 01_basics/              # 基础概念
│   ├── 01_hello_world.py   # Ray 入门 Hello World
│   └── 02_objects_put_get.py  # 对象存储与传递
├── 02_actors/              # Actors 有状态服务
│   └── 01_actor_basics.py  # Actor 基础用法
├── 03_parallel/            # 并行计算
│   └── 01_parallel_tasks.py  # 并行任务与性能对比
├── 04_advanced/            # 高级应用
│   └── 01_distributed_data_processing.py  # 分布式数据处理
└── README.md               # 本文档
```

## 核心概念（第一性原理）

### 1. Ray 是什么？

Ray 是一个**统一的分布式计算框架**，让你能够：
- 像写单机 Python 一样写分布式程序
- 轻松从笔记本扩展到数千个节点的集群
- 支持各种工作负载：机器学习、数据处理、科学计算等

### 2. 三大核心抽象

Ray 的设计基于三个核心概念：

#### Tasks（任务）
- 无状态的远程函数
- 使用 `@ray.remote` 装饰器
- 调用时使用 `.remote()` 语法
- 返回 ObjectRef（未来对象）

```python
@ray.remote
def my_function(x):
    return x * x

# 调用远程函数
ref = my_function.remote(5)
result = ray.get(ref)
```

#### Actors（演员）
- 有状态的工作进程
- 使用 `@ray.remote` 装饰类
- 保持状态，提供远程方法调用
- 每个 Actor 实例独立运行

```python
@ray.remote
class Counter:
    def __init__(self):
        self.value = 0
    
    def increment(self):
        self.value += 1
        return self.value

# 创建 Actor
counter = Counter.remote()
# 调用方法
ref = counter.increment.remote()
```

#### Objects（对象）
- 分布式对象存储
- 使用 `ray.put()` 存入对象
- 使用 `ray.get()` 获取对象
- 对象引用（ObjectRef）可在任务间传递

```python
# 存入对象
ref = ray.put([1, 2, 3])
# 获取对象
data = ray.get(ref)
```

## 学习路径

### 第一步：基础入门

运行 [01_hello_world.py](01_basics/01_hello_world.py)：
```bash
cd ray_learning
python 01_basics/01_hello_world.py
```

学习要点：
- `ray.init()` 初始化集群
- `@ray.remote` 装饰器
- `.remote()` 调用远程函数
- `ray.get()` 获取结果
- 并行执行多个任务

### 第二步：对象存储

运行 [02_objects_put_get.py](01_basics/02_objects_put_get.py)：
```bash
python 01_basics/02_objects_put_get.py
```

学习要点：
- `ray.put()` 将数据存入分布式存储
- ObjectRef 的传递和引用
- 任务依赖链的构建
- 避免重复序列化

### 第三步：Actors 有状态服务

运行 [01_actor_basics.py](02_actors/01_actor_basics.py)：
```bash
python 02_actors/01_actor_basics.py
```

学习要点：
- 定义 Actor 类
- 创建 Actor 实例
- 调用 Actor 方法
- 状态保持的特性
- 多个独立 Actor 实例

### 第四步：并行计算与性能

运行 [01_parallel_tasks.py](03_parallel/01_parallel_tasks.py)：
```bash
python 03_parallel/01_parallel_tasks.py
```

学习要点：
- 串行 vs 并行性能对比
- 数据分块处理
- `ray.wait()` 处理部分完成的任务
- 并行映射（Map）模式

### 第五步：高级应用

运行 [01_distributed_data_processing.py](04_advanced/01_distributed_data_processing.py)：
```bash
python 04_advanced/01_distributed_data_processing.py
```

学习要点：
- 构建分布式数据处理 Pipeline
- 数据清洗、聚合、分析
- 使用 Actor 进行实时统计
- 任务依赖图的构建

## 关键 API 速查表

| API | 用途 | 示例 |
|-----|------|------|
| `ray.init()` | 初始化 Ray 集群 | `ray.init()` |
| `@ray.remote` | 装饰远程函数/类 | `@ray.remote def f(): pass` |
| `f.remote()` | 调用远程函数 | `ref = f.remote()` |
| `ray.get(ref)` | 获取对象值 | `result = ray.get(ref)` |
| `ray.put(obj)` | 存入对象 | `ref = ray.put([1,2,3])` |
| `ray.wait(refs)` | 等待任务完成 | `done, remaining = ray.wait(refs)` |
| `ray.shutdown()` | 关闭 Ray | `ray.shutdown()` |

## 设计模式

### 1. 并行 Map

```python
@ray.remote
def process(x):
    return x * 2

refs = [process.remote(x) for x in data]
results = ray.get(refs)
```

### 2. 数据分块处理

```python
chunks = split_data(data, num_chunks)
refs = [process_chunk.remote(chunk) for chunk in chunks]
results = ray.get(refs)
```

### 3. Actor 池

```python
actors = [Worker.remote() for _ in range(num_workers)]
# 分发任务到不同 Actor
```

### 4. Pipeline 模式

```python
a_ref = step1.remote()
b_ref = step2.remote(a_ref)
c_ref = step3.remote(b_ref)
result = ray.get(c_ref)
```

## Ray 生态系统

Ray 不仅是一个底层框架，还提供了丰富的 AI 库：

- **Ray Data**: 可扩展的数据加载和预处理
- **Ray Train**: 分布式深度学习训练
- **Ray Tune**: 可扩展的超参数调优
- **Ray RLlib**: 可扩展的强化学习
- **Ray Serve**: 可扩展的模型服务

## 进阶资源

- 官方文档: https://docs.ray.io
- Ray 白皮书: https://docs.ray.io/en/latest/ray-contribute/whitepaper.html
- GitHub: https://github.com/ray-project/ray

## 运行示例代码

确保已安装 Ray：
```bash
pip install ray
```

然后按顺序运行各个示例文件。

## 总结

从第一性原理理解 Ray：
1. **Tasks**: 无状态远程函数，并行执行
2. **Actors**: 有状态工作进程，保持状态
3. **Objects**: 分布式对象存储，高效传递数据

通过这三个核心概念，Ray 让分布式编程变得像写单机 Python 一样简单！
