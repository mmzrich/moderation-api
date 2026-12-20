import asyncpg
import pytest

from schemas.prediction import PredictionRequest

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


async def test_user_create_and_get(users_repository):
    user_id = await users_repository.create(
        first_name="Иван",
        last_name="Петров",
        is_verified=True,
        violations_qty=2,
    )

    user = await users_repository.get(user_id)

    assert user_id > 0
    assert dict(user) == {
        "id": user_id,
        "first_name": "Иван",
        "last_name": "Петров",
        "is_verified": True,
        "violations_qty": 2,
    }


async def test_user_defaults(users_repository):
    user_id = await users_repository.create(first_name="Иван", last_name="Петров")

    user = await users_repository.get(user_id)

    assert user["is_verified"] is False
    assert user["violations_qty"] == 0


async def test_item_create_and_get(users_repository, items_repository):
    seller_id = await users_repository.create(first_name="Иван", last_name="Петров")
    item_id = await items_repository.create(
        seller_id=seller_id,
        name="Велосипед",
        description="Городской велосипед",
        category=2,
        images_qty=3,
    )

    item = await items_repository.get(item_id)

    assert item_id > 0
    assert dict(item) == {
        "id": item_id,
        "seller_id": seller_id,
        "name": "Велосипед",
        "description": "Городской велосипед",
        "category": 2,
        "images_qty": 3,
    }


async def test_item_defaults(users_repository, items_repository):
    seller_id = await users_repository.create(first_name="Иван", last_name="Петров")
    item_id = await items_repository.create(
        seller_id=seller_id,
        name="Велосипед",
        description="Городской велосипед",
        category=2,
    )

    item = await items_repository.get(item_id)

    assert item["images_qty"] == 0


async def test_missing_records_return_none(users_repository, items_repository):
    assert await users_repository.get(-1) is None
    assert await items_repository.get(-1) is None
    assert await items_repository.get_for_prediction(-1) is None


@pytest.mark.parametrize("is_verified", [False, True])
async def test_get_for_prediction_joins_seller(
    users_repository, items_repository, is_verified
):
    seller_id = await users_repository.create(
        first_name="Иван", last_name="Петров", is_verified=is_verified
    )
    item_id = await items_repository.create(
        seller_id=seller_id,
        name="Велосипед",
        description="Городской велосипед",
        category=2,
        images_qty=3,
    )

    prediction = await items_repository.get_for_prediction(item_id)

    assert isinstance(prediction, PredictionRequest)
    assert prediction.model_dump() == {
        "seller_id": seller_id,
        "is_verified_seller": is_verified,
        "item_id": item_id,
        "name": "Велосипед",
        "description": "Городской велосипед",
        "category": 2,
        "images_qty": 3,
    }


async def test_item_requires_existing_seller(connection, items_repository):
    missing_seller_id = await connection.fetchval(
        "SELECT COALESCE(MAX(id), 0) + 1 FROM users"
    )

    with pytest.raises(asyncpg.ForeignKeyViolationError):
        async with connection.transaction():
            await items_repository.create(
                seller_id=missing_seller_id,
                name="Велосипед",
                description="Городской велосипед",
                category=2,
            )


async def test_user_violations_cannot_be_negative(connection, users_repository):
    with pytest.raises(asyncpg.CheckViolationError):
        async with connection.transaction():
            await users_repository.create(
                first_name="Иван", last_name="Петров", violations_qty=-1
            )


async def test_item_images_cannot_be_negative(
    connection, users_repository, items_repository
):
    seller_id = await users_repository.create(first_name="Иван", last_name="Петров")

    with pytest.raises(asyncpg.CheckViolationError):
        async with connection.transaction():
            await items_repository.create(
                seller_id=seller_id,
                name="Велосипед",
                description="Городской велосипед",
                category=2,
                images_qty=-1,
            )
