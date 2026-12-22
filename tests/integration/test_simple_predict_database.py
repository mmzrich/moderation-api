import pytest

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


@pytest.mark.parametrize(
    ("is_verified", "images_qty", "expected"),
    [(False, 0, True), (True, 0, False)],
)
async def test_simple_predict_uses_database_item(
    api_client, users_repository, items_repository, is_verified, images_qty, expected
):
    seller_id = await users_repository.create(
        first_name="Иван", last_name="Петров", is_verified=is_verified
    )
    item_id = await items_repository.create(
        seller_id=seller_id,
        name="Велосипед",
        description="Городской велосипед",
        category=2,
        images_qty=images_qty,
    )

    response = await api_client.post("/simple_predict", json={"item_id": item_id})

    assert response.status_code == 200
    assert type(response.json()) is bool
    assert response.json() is expected
