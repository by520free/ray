#!/usr/bin/env python3
"""
Ray 高级应用：分布式数据处理
第一性原理理解：用 Ray 构建分布式数据处理 Pipeline
"""
import ray
import time
import random
from typing import List, Dict, Tuple


def main():
    ray.init()
    print("=" * 60)
    print("Ray 高级应用：分布式数据处理 Pipeline")
    print("=" * 60)
    print()

    # 1. 模拟数据生成
    print("1. 模拟数据生成")
    print("-" * 60)

    def generate_data(n: int) -> List[Dict]:
        """生成模拟销售数据"""
        data = []
        products = ["手机", "电脑", "平板", "耳机", "充电器"]
        regions = ["华北", "华东", "华南", "西南", "西北"]
        for _ in range(n):
            record = {
                "product": random.choice(products),
                "region": random.choice(regions),
                "sales": random.randint(100, 10000),
                "quantity": random.randint(1, 100),
                "timestamp": time.time() - random.randint(0, 86400 * 30)
            }
            data.append(record)
        return data

    # 生成数据
    raw_data = generate_data(10000)
    print(f"✓ 生成 {len(raw_data)} 条销售记录")
    print(f"  示例记录: {raw_data[0]}")
    print()

    # 2. 分布式数据清洗
    print("2. 分布式数据清洗")
    print("-" * 60)

    @ray.remote
    def clean_data_chunk(chunk: List[Dict]) -> List[Dict]:
        """清洗数据块"""
        cleaned = []
        for record in chunk:
            # 过滤掉无效数据
            if record["sales"] > 0 and record["quantity"] > 0:
                # 计算单价
                record["unit_price"] = record["sales"] / record["quantity"]
                cleaned.append(record)
        return cleaned

    # 分块处理
    num_chunks = 4
    chunk_size = len(raw_data) // num_chunks
    chunks = [raw_data[i:i+chunk_size] for i in range(0, len(raw_data), chunk_size)]

    print(f"数据分块: {num_chunks} 块")

    # 并行清洗
    start_time = time.time()
    cleaned_refs = [clean_data_chunk.remote(chunk) for chunk in chunks]
    cleaned_chunks = ray.get(cleaned_refs)
    cleaned_data = [record for chunk in cleaned_chunks for record in chunk]
    clean_time = time.time() - start_time

    print(f"✓ 数据清洗完成")
    print(f"  清洗后记录数: {len(cleaned_data)}")
    print(f"  耗时: {clean_time:.4f} 秒")
    print()

    # 3. 分布式聚合分析
    print("3. 分布式聚合分析")
    print("-" * 60)

    @ray.remote
    def aggregate_by_product(chunk: List[Dict]) -> Dict[str, Dict]:
        """按产品聚合"""
        agg = {}
        for record in chunk:
            product = record["product"]
            if product not in agg:
                agg[product] = {
                    "total_sales": 0,
                    "total_quantity": 0,
                    "count": 0
                }
            agg[product]["total_sales"] += record["sales"]
            agg[product]["total_quantity"] += record["quantity"]
            agg[product]["count"] += 1
        return agg

    # 并行聚合
    agg_refs = [aggregate_by_product.remote(chunk) for chunk in cleaned_chunks]
    agg_results = ray.get(agg_refs)

    # 合并结果
    final_agg = {}
    for result in agg_results:
        for product, stats in result.items():
            if product not in final_agg:
                final_agg[product] = stats.copy()
            else:
                final_agg[product]["total_sales"] += stats["total_sales"]
                final_agg[product]["total_quantity"] += stats["total_quantity"]
                final_agg[product]["count"] += stats["count"]

    print("✓ 产品聚合结果:")
    for product, stats in sorted(final_agg.items()):
        avg_price = stats["total_sales"] / stats["total_quantity"]
        print(f"  {product}:")
        print(f"    总销售额: ¥{stats['total_sales']:,.2f}")
        print(f"    总销量: {stats['total_quantity']} 件")
        print(f"    平均单价: ¥{avg_price:.2f}")
        print(f"    记录数: {stats['count']}")
    print()

    # 4. 使用 Actor 进行实时统计
    print("4. 使用 Actor 进行实时统计")
    print("-" * 60)

    @ray.remote
    class RealTimeStats:
        """实时统计 Actor"""

        def __init__(self):
            self.total_sales = 0
            self.total_quantity = 0
            self.record_count = 0
            self.product_stats = {}

        def add_record(self, record: Dict):
            """添加一条记录"""
            self.total_sales += record["sales"]
            self.total_quantity += record["quantity"]
            self.record_count += 1

            product = record["product"]
            if product not in self.product_stats:
                self.product_stats[product] = {"sales": 0, "quantity": 0}
            self.product_stats[product]["sales"] += record["sales"]
            self.product_stats[product]["quantity"] += record["quantity"]

        def add_batch(self, records: List[Dict]):
            """批量添加记录"""
            for record in records:
                self.add_record(record)

        def get_summary(self) -> Dict:
            """获取统计摘要"""
            return {
                "total_sales": self.total_sales,
                "total_quantity": self.total_quantity,
                "record_count": self.record_count,
                "product_stats": self.product_stats.copy()
            }

    # 创建统计 Actor
    stats_actor = RealTimeStats.remote()

    # 流式添加数据
    print("流式添加数据到统计 Actor:")
    batch_size = 1000
    for i in range(0, len(cleaned_data), batch_size):
        batch = cleaned_data[i:i+batch_size]
        stats_actor.add_batch.remote(batch)
        if (i + batch_size) % 2000 == 0:
            print(f"  已处理 {min(i + batch_size, len(cleaned_data))} 条记录")

    # 获取最终统计
    summary = ray.get(stats_actor.get_summary.remote())
    print()
    print("✓ 实时统计结果:")
    print(f"  总销售额: ¥{summary['total_sales']:,.2f}")
    print(f"  总销量: {summary['total_quantity']} 件")
    print(f"  记录数: {summary['record_count']}")
    print()

    # 5. 任务依赖图
    print("5. 任务依赖图示例")
    print("-" * 60)

    @ray.remote
    def load_data():
        """步骤1：加载数据"""
        time.sleep(0.1)
        return [1, 2, 3, 4, 5]

    @ray.remote
    def preprocess(data):
        """步骤2：预处理"""
        time.sleep(0.1)
        return [x * 2 for x in data]

    @ray.remote
    def feature_engineering(data):
        """步骤3：特征工程"""
        time.sleep(0.1)
        return [x ** 2 for x in data]

    @ray.remote
    def train_model(features):
        """步骤4：训练模型"""
        time.sleep(0.1)
        return sum(features) / len(features)

    @ray.remote
    def evaluate(model, data):
        """步骤5：评估"""
        time.sleep(0.1)
        return model * 0.9

    # 构建 Pipeline
    print("构建 ML Pipeline:")
    print("  load_data → preprocess → feature_engineering → train_model → evaluate")

    raw_ref = load_data.remote()
    processed_ref = preprocess.remote(raw_ref)
    features_ref = feature_engineering.remote(processed_ref)
    model_ref = train_model.remote(features_ref)
    result_ref = evaluate.remote(model_ref, processed_ref)

    final_result = ray.get(result_ref)
    print(f"✓ Pipeline 执行完成，最终结果: {final_result:.4f}")
    print()

    ray.shutdown()
    print("✓ 完成！")


if __name__ == "__main__":
    main()
