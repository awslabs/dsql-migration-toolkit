# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""v0.1.607: MySQL views as SHOW CREATE VIEW stores them, converted with their column types.

An ordinary reporting view stays Automatic: MySQL writes a character set before a string
(``_utf8mb4'x'``), a collation after an expression (``(x collate utf8mb4_bin)``), a negative
number as ``-(4)`` and a bit literal as ``0x01`` in it, and none of these alone is a reason to
review the view. The ones that do need a review are listed with the note they get."""

from __future__ import annotations

import pytest

from dsql_migrator.core.assessor import CompatibilityAssessor
from dsql_migrator.core.converter import SchemaConverter
from dsql_migrator.core.models import Classification, ColumnDef, SourceInventory, SourceType, TableDef, ViewDef

_TABLES = {
    "customer": "customer_id int, store_id int, first_name varchar(45), last_name varchar(45), "
    "email varchar(50), address_id int, active tinyint(1), create_date datetime, phone varchar(20)",
    "address": "address_id int, address varchar(50), district varchar(20), city_id int, "
    "postal_code varchar(10), phone varchar(20)",
    "city": "city_id int, city varchar(50), country_id int",
    "country": "country_id int, country varchar(50)",
    "payment": "payment_id int, customer_id int, staff_id int, rental_id int, amount decimal(5;2), "
    "payment_date datetime",
    "film": "film_id int, title varchar(128), description text, rental_rate decimal(4;2), length int, "
    "rating varchar(5), last_update timestamp",
    "category": "category_id int, name varchar(25)",
    "film_category": "film_id int, category_id int",
    "app_user": "id bigint, username varchar(255), email varchar(255), enabled bit(1), locked bit(1), "
    "flags int unsigned, api_key binary(16), token varbinary(64), avatar blob, card_no varchar(19), "
    "settings json, created_at datetime(6), role varchar(20)",
    "orders": "id bigint, user_id bigint, status varchar(20), total decimal(12;2), currency char(3), "
    "paid tinyint(1), placed_on date, note text, ref varchar(64)",
    "order_item": "id bigint, order_id bigint, sku varchar(40), qty int, unit_price decimal(12;2), weight double",
    "article": "id bigint, title varchar(200), body text, author_id bigint, published bit(1)",
}


def _table(name: str, columns: str) -> TableDef:
    defs = [column.strip().split(" ", 1) for column in columns.split(",")]
    return TableDef(
        name=f"shop.{name}",
        columns=[ColumnDef(name=n, mysql_type=t.replace(";", ",")) for n, t in defs],
        primary_key=[defs[0][0]],
    )


_INVENTORY = [_table(name, columns) for name, columns in _TABLES.items()]

# As MySQL 8 stores them. Each converts with nothing to review.
_AUTOMATIC = {
    "customer_list": "select `cu`.`customer_id` AS `ID`,concat(`cu`.`first_name`,_utf8mb4' ',`cu`.`last_name`) AS "
    "`name`,`a`.`address` AS `address`,`a`.`postal_code` AS `zip code`,`a`.`phone` AS `phone`,`city`.`city` AS "
    "`city`,`country`.`country` AS `country`,if(`cu`.`active`,_utf8mb4'active',_utf8mb4'') AS `notes`,"
    "`cu`.`store_id` AS `SID` from (((`customer` `cu` join `address` `a` on((`cu`.`address_id` = "
    "`a`.`address_id`))) join `city` on((`a`.`city_id` = `city`.`city_id`))) join `country` on((`city`."
    "`country_id` = `country`.`country_id`)))",
    "old_customer_list": "select `cu`.`customer_id` AS `ID`,concat(`cu`.`first_name`,_latin1' ',`cu`.`last_name`) "
    "AS `name`,if(`cu`.`active`,_latin1'active',_latin1'') AS `notes` from `customer` `cu`",
    "sales_by_city": "select concat(`c`.`city`,_utf8mb4',',`cy`.`country`) AS `store`,sum(`p`.`amount`) AS "
    "`total_sales` from ((((`payment` `p` join `customer` `cu` on((`p`.`customer_id` = `cu`.`customer_id`))) join "
    "`address` `a` on((`cu`.`address_id` = `a`.`address_id`))) join `city` `c` on((`a`.`city_id` = `c`.`city_id`))) "
    "join `country` `cy` on((`c`.`country_id` = `cy`.`country_id`))) group by `cy`.`country`,`c`.`city` order by "
    "`cy`.`country`,`c`.`city`",
    "sales_by_category": "select `c`.`name` AS `category`,count(0) AS `films`,avg(`f`.`rental_rate`) AS `rate` from "
    "((`film` `f` join `film_category` `fc` on((`f`.`film_id` = `fc`.`film_id`))) join `category` `c` on((`fc`."
    "`category_id` = `c`.`category_id`))) group by `c`.`name`",
    "film_titles": "select `f`.`film_id` AS `FID`,group_concat(concat(`c`.`name`,_utf8mb4': ',`f`.`title`) "
    "separator ', ') AS `titles` from ((`film` `f` join `film_category` `fc` on((`f`.`film_id` = `fc`.`film_id`))) "
    "join `category` `c` on((`fc`.`category_id` = `c`.`category_id`))) group by `f`.`film_id`",
    "film_names": "select `film`.`film_id` AS `id`,concat(ucase(substr(`film`.`title`,1,1)),lcase(substr(`film`."
    "`title`,2,length(`film`.`title`)))) AS `nice` from `film`",
    "enabled_users": "select `u`.`id` AS `id`,`u`.`username` AS `username` from `app_user` `u` where ((`u`."
    "`enabled` = 0x01) and (`u`.`locked` = 0x00))",
    "user_state": "select `u`.`id` AS `id`,(case when (`u`.`enabled` = 0x01) then 'on' else 'off' end) AS `state` "
    "from `app_user` `u`",
    "user_state_simple_case": "select `u`.`id` AS `id`,(case `u`.`enabled` when 0x01 then _utf8mb4'on' else "
    "_utf8mb4'off' end) AS `state` from `app_user` `u`",
    "enabled_count": "select `u`.`role` AS `role`,sum((case when (`u`.`enabled` = 0x01) then 1 else 0 end)) AS `n` "
    "from `app_user` `u` group by `u`.`role`",
    "admin_flags": "select `u`.`id` AS `id` from `app_user` `u` where ((`u`.`flags` & 0x04) <> 0)",
    "one_key": "select `u`.`id` AS `id` from `app_user` `u` where (`u`.`api_key` = "
    "0x00112233445566778899aabbccddeeff)",
    "token_prefix": "select `u`.`id` AS `id` from `app_user` `u` where (`u`.`token` = _binary'abc')",
    "masked_card": "select `u`.`id` AS `id`,concat('**** ',substr(`u`.`card_no`,-(4))) AS `card` from `app_user` `u`",
    "phone_tail": "select `c`.`customer_id` AS `id`,substr(`c`.`phone`,-(4),2) AS `tail` from `customer` `c` where "
    "(substr(`c`.`phone`,-(4)) = '1234')",
    "avatar_tail": "select `u`.`id` AS `id`,substr(`u`.`avatar`,-(8)) AS `tail` from `app_user` `u`",
    "mail_domain": "select `u`.`id` AS `id`,substr(`u`.`email`,(locate('@',`u`.`email`) + 1)) AS `domain` from "
    "`app_user` `u`",
    "file_extension": "select `o`.`id` AS `id`,substr(`o`.`ref`,((length(`o`.`ref`) - locate('.',reverse(`o`.`ref`"
    "))) + 2)) AS `ext` from `orders` `o`",
    "mail_exact": "select `u`.`id` AS `id` from `app_user` `u` where (`u`.`email` = (`u`.`username` collate "
    "utf8mb4_bin))",
    "sorted_exact": "select `u`.`id` AS `id`,`u`.`username` AS `username` from `app_user` `u` order by (`u`."
    "`username` collate utf8mb4_0900_bin)",
    "converted_note": "select `o`.`id` AS `id`,(convert(`o`.`note` using utf8mb4) collate utf8mb4_bin) AS `note` "
    "from `orders` `o`",
    "accent_sensitive": "select `u`.`id` AS `id` from `app_user` `u` where (`u`.`role` = (_utf8mb4'Admin' collate "
    "utf8mb4_0900_as_cs))",
    "paid_orders": "select `o`.`id` AS `id`,`o`.`total` AS `total` from `orders` `o` where (`o`.`paid` = 1)",
    "paid_hex": "select `o`.`id` AS `id`,`o`.`total` AS `total` from `orders` `o` where (`o`.`paid` = 0x01)",
    "daily_totals": "select cast(`o`.`placed_on` as date) AS `day`,sum(`o`.`total`) AS `total`,count(distinct `o`."
    "`user_id`) AS `users` from `orders` `o` group by cast(`o`.`placed_on` as date)",
    "monthly_totals": "select date_format(`o`.`placed_on`,'%Y-%m') AS `month`,sum(`o`.`total`) AS `total` from "
    "`orders` `o` group by date_format(`o`.`placed_on`,'%Y-%m')",
    "monthly_introduced": "select date_format(`o`.`placed_on`,_utf8mb4'%Y-%m') AS `month` from `orders` `o`",
    "order_value": "select `i`.`order_id` AS `order_id`,sum((`i`.`qty` * `i`.`unit_price`)) AS `value` from "
    "`order_item` `i` group by `i`.`order_id` having (sum((`i`.`qty` * `i`.`unit_price`)) > 100)",
    "last_order": "select `o`.`user_id` AS `user_id`,max(`o`.`placed_on`) AS `last` from `orders` `o` group by `o`."
    "`user_id`",
    "recent_orders": "select `o`.`id` AS `id` from `orders` `o` where (`o`.`placed_on` >= (curdate() - interval 30 "
    "day))",
    "order_status": "select `o`.`id` AS `id`,ifnull(`o`.`status`,_utf8mb4'new') AS `status` from `orders` `o`",
    "status_in": "select `o`.`id` AS `id` from `orders` `o` where (`o`.`status` in (_utf8mb4'paid',_utf8mb4'sent'))",
    "status_like": "select `o`.`id` AS `id` from `orders` `o` where (`o`.`ref` like _utf8mb4'EU-%')",
    "user_theme": "select `u`.`id` AS `id`,json_unquote(json_extract(`u`.`settings`,'$.theme')) AS `theme` from "
    "`app_user` `u`",
    "user_theme_introduced": "select `u`.`id` AS `id`,json_unquote(json_extract(`u`.`settings`,_utf8mb4'$.theme')) "
    "AS `theme` from `app_user` `u`",
    "orders_and_items": "select `o`.`id` AS `id`,'order' AS `kind` from `orders` `o` union all select `i`.`id` AS "
    "`id`,_utf8mb4'item' AS `kind` from `order_item` `i`",
    "published_articles": "select `a`.`id` AS `id`,left(`a`.`body`,200) AS `teaser` from `article` `a` where (`a`."
    "`published` = 0x01)",
    "ranked_orders": "select `o`.`id` AS `id`,row_number() OVER (PARTITION BY `o`.`user_id` ORDER BY `o`.`placed_on` "
    "desc )  AS `rn` from `orders` `o`",
    "stock_split": "select `i`.`id` AS `id`,substr(`i`.`sku`,1,3) AS `family`,right(`i`.`sku`,2) AS `size` from "
    "`order_item` `i`",
    "user_without_orders": "select `u`.`id` AS `id` from (`app_user` `u` left join `orders` `o` on((`o`.`user_id` = "
    "`u`.`id`))) where (`o`.`id` is null)",
    "trimmed": "select `c`.`customer_id` AS `id`,trim(`c`.`first_name`) AS `n`,lpad(`c`.`customer_id`,8,_utf8mb4'0') "
    "AS `code` from `customer` `c`",
}

# Each needs a review: the words of its note, and what its view holds.
_REVIEWED = {
    "mail_any_case": (
        "select `u`.`id` AS `id` from (`app_user` `u` join `customer` `c` on((`u`.`email` = (`c`.`email` collate "
        "utf8mb4_unicode_ci))))",
        "COLLATE utf8mb4_unicode_ci is left out", '"u"."email" = "c"."email"',
    ),
    "status_rollup": (
        "select `o`.`status` AS `status`,`o`.`currency` AS `currency`,sum(`o`.`total`) AS `total` from `orders` `o` "
        "group by `o`.`status`,`o`.`currency` with rollup",
        "WITH ROLLUP is written GROUP BY ROLLUP (...)", 'GROUP BY ROLLUP ( "o"."status", "o"."currency" )',
    ),
    "article_search": (
        "select `a`.`id` AS `id` from `article` `a` where (match `a`.`title`,`a`.`body` against ('+mysql -oracle' in "
        "boolean mode))",
        "Amazon OpenSearch Service", 'MATCH("a"."title", "a"."body") AGAINST(\'+mysql -oracle\' IN BOOLEAN MODE)',
    ),
    "tail_computed": (
        "select `c`.`customer_id` AS `id`,substr(`c`.`phone`,(length(`c`.`phone`) - 3)) AS `t` from `customer` `c`",
        "can be 0 or negative", 'SUBSTRING("c"."phone" FROM ( OCTET_LENGTH("c"."phone") - 3 ))',
    ),
    "from_the_at_sign": (
        "select `u`.`id` AS `id`,substr(`u`.`email`,locate('@',`u`.`email`)) AS `host` from `app_user` `u`",
        "can be 0 or negative", "SUBSTRING(\"u\".\"email\" FROM POSITION('@' IN \"u\".\"email\"))",
    ),
    "enabled_or_zero": (
        "select `u`.`id` AS `id`,ifnull(`u`.`enabled`,0x00) AS `enabled` from `app_user` `u`",
        "x'00' is a MySQL hexadecimal literal", 'COALESCE("u"."enabled", x\'00\')',
    ),
    "latin1_text": (
        "select `u`.`id` AS `id`,concat(`u`.`username`,_latin1'é') AS `n` from `app_user` `u`",
        "names the character set of its literal", "_latin1 'é'",
    ),
}


def _view(name: str, body: str) -> ViewDef:
    return ViewDef(
        name=f"shop.{name}",
        definition="CREATE ALGORITHM=UNDEFINED DEFINER=`app`@`%` SQL SECURITY DEFINER VIEW "
        f"`shop`.`{name}` AS {body}",
    )


def _converted(name: str, body: str):
    result = SchemaConverter(source_type=SourceType.MYSQL).convert_view(_view(name, body), tables=_INVENTORY)
    return " ".join(result.target_ddl.split()), [w.message for w in result.warnings]


@pytest.mark.parametrize("name", _AUTOMATIC)
def test_an_ordinary_stored_view_stays_automatic(name: str) -> None:
    ddl, notes = _converted(name, _AUTOMATIC[name])
    assert notes == []
    for mysql_only in ("_utf8mb4", "_latin1", "_binary", "COLLATE", " x'", " b'"):
        assert mysql_only not in ddl


@pytest.mark.parametrize("name", _REVIEWED)
def test_a_stored_view_that_needs_a_review_says_why(name: str) -> None:
    body, note, written = _REVIEWED[name]
    ddl, notes = _converted(name, body)
    assert len(notes) == 1 and note in notes[0]
    assert written in ddl


def test_evaluation_grades_the_stored_views_as_schema_conversion_does() -> None:
    bodies = {**_AUTOMATIC, **{name: body for name, (body, _note, _ddl) in _REVIEWED.items()}}
    report = CompatibilityAssessor(source_type=SourceType.MYSQL).assess(
        SourceInventory(tables=_INVENTORY, views=[_view(name, body) for name, body in bodies.items()])
    )
    graded = {item.object_name: item.classification for item in report.items}
    for name in bodies:
        expected = Classification.MANUAL if name in _REVIEWED else Classification.AUTO
        assert graded[f"shop.{name}"] is expected, name
