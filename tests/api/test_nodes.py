def test_list_nodes_returns_empty_list(api_client) -> None:
    response = api_client.get("/nodes")

    assert response.status_code == 200
    assert response.json() == []