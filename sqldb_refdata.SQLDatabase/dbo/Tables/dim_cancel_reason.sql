CREATE TABLE [dbo].[dim_cancel_reason] (
    [cancel_code]   VARCHAR (1)  NOT NULL,
    [cancel_reason] VARCHAR (50) NULL,
    PRIMARY KEY CLUSTERED ([cancel_code] ASC)
);


GO

