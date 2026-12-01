"""
DataNexus AI - Phase 8 Generative AI & RAG Engine Test Suite
Tests semantic vector retrieval, relevance scoring, grounded citations, and intent routing.
"""
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from src.rag.lakehouse_rag import LakehouseRAGEngine

def test_rag_indexing():
    """Verify semantic knowledge base indexes data across all lakehouse tiers."""
    rag = LakehouseRAGEngine()
    assert len(rag.knowledge_chunks) >= 10, f"Expected >= 10 chunks, got {len(rag.knowledge_chunks)}"
    assert rag.tfidf_matrix is not None
    
    categories = set(c["category"] for c in rag.knowledge_chunks)
    assert "Product Analytics" in categories
    assert "Customer Profile" in categories
    assert "Infrastructure & Storage" in categories
    print(f"✓ Indexed {len(rag.knowledge_chunks)} chunks across categories: {categories}")
    return rag

def test_fraud_query_retrieval(rag):
    """Verify fraud queries correctly retrieve anomaly chunks from Gold Lake."""
    query = "Which transactions were flagged as fraud or high risk?"
    res = rag.query(query)
    
    assert res["intent"] == "fraud_analysis"
    assert "Fraud" in res["headline"] or "Anomaly" in res["headline"]
    assert len(res["evidence_rows"]) >= 1
    assert len(res["key_insights"]) >= 1
    assert "gold/anomaly_detection_results.parquet" in [row["Source Tier"] for row in res["evidence_rows"]]
    print("✓ Fraud & anomaly retrieval correctly prioritized gold/anomaly_detection_results.parquet")

def test_product_query_retrieval(rag):
    """Verify product queries retrieve Gold daily product performance mart."""
    query = "Which products generated the highest revenue and order volume?"
    res = rag.query(query)
    
    assert res["intent"] == "product_analytics"
    assert "Product" in res["headline"] or "Revenue" in res["headline"]
    assert len(res["evidence_rows"]) >= 1
    assert "gold/daily_product_performance.parquet" in [row["Source Tier"] for row in res["evidence_rows"]]
    print("✓ Product query correctly prioritized gold/daily_product_performance.parquet")

def test_customer_query_retrieval(rag):
    """Verify customer profile query retrieves user financial profile mart."""
    query = "Summarize customer lifetime spend and high value transactions"
    res = rag.query(query)
    
    assert res["intent"] == "customer_profile"
    assert "Customer" in res["headline"]
    assert "gold/user_financial_profile.parquet" in [row["Source Tier"] for row in res["evidence_rows"]]
    print("✓ Customer query correctly prioritized gold/user_financial_profile.parquet")

def test_storage_query_retrieval(rag):
    """Verify storage query retrieves lakehouse metadata catalog."""
    query = "What is the total data lake footprint in MB and Snappy compression ratio?"
    res = rag.query(query)
    
    assert res["intent"] == "storage_health"
    assert "Storage" in res["headline"]
    assert "Lakehouse Metadata Catalog" in [row["Source Tier"] for row in res["evidence_rows"]]
    print("✓ Storage query correctly prioritized Lakehouse Metadata Catalog")

def test_out_of_domain_fallback(rag):
    """Verify out-of-domain query handles gracefully with structured fallback evidence."""
    query = "Explain quantum computing weather predictions"
    res = rag.query(query)
    
    assert "headline" in res
    assert "summary" in res
    assert len(res["evidence_rows"]) >= 1
    assert "aws_architecture" in res
    print("✓ Out-of-domain query handled gracefully with fallback citations")

if __name__ == "__main__":
    print("Running Lakehouse RAG Engine Verification Suite...")
    rag = test_rag_indexing()
    test_fraud_query_retrieval(rag)
    test_product_query_retrieval(rag)
    test_customer_query_retrieval(rag)
    test_storage_query_retrieval(rag)
    test_out_of_domain_fallback(rag)
    print("\n🎉 ALL RAG ENGINE TESTS PASSED WITH 100% SUCCESS!")
