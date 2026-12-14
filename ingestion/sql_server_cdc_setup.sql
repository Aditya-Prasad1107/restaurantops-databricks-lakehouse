-- SQL Server change data capture setup for the lakehouse ingestion pipeline.
-- Enable Change Data Capture (CDC) on Azure SQL Database & Source Tables
USE restaurantops;
GO

EXEC sys.sp_cdc_enable_db;
GO

EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'historical_orders', @role_name = NULL;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'reviews',           @role_name = NULL;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'customers',         @role_name = NULL;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'menu_items',        @role_name = NULL;
EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'restaurants',       @role_name = NULL;
GO
