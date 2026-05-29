CREATE TABLE [dbo].[dim_airline] (
    [airline_code] VARCHAR (10)  NOT NULL,
    [airline_name] VARCHAR (100) NULL,
    [country]      VARCHAR (50)  NULL,
    PRIMARY KEY CLUSTERED ([airline_code] ASC)
);


GO

