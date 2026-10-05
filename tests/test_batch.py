import pyarrow as pa

dicta = {"column_a":[1,2,3,4,5,6, None],
    "column_b":["one", "two", "three", "four", "five", "six","seven"]}

batch = pa.record_batch(data = dicta)
print(batch.schema)
print(batch)
for i in zip(*batch.to_pydict().values()):
    print(i)
