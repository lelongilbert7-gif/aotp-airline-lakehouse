CREATE TABLE [dbo].[dim_airport] (
    [iata_code]    VARCHAR (10)  NOT NULL,
    [airport_name] VARCHAR (150) NULL,
    [city]         VARCHAR (100) NULL,
    [country]      VARCHAR (50)  NULL,
    [latitude]     FLOAT (53)    NULL,
    [longitude]    FLOAT (53)    NULL,
    [timezone]     VARCHAR (50)  NULL,
    PRIMARY KEY CLUSTERED ([iata_code] ASC)
);


GO

