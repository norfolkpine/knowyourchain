def test_package_imports():
    import kyc
    assert kyc is not None


def test_spark_fixture(spark):
    assert spark.range(3).count() == 3
